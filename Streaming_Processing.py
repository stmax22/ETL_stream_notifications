import logging
from pyspark import StorageLevel
from pyspark.sql import functions as F
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType
)
from connection import (
    query_checkpoint,
    kafka_security_options,
    postgresql_read_security_options,
    postgresql_write_security_options,
    topic_name_out,
    topic_name_in
)

# Задаем формат лог-сообщений.
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')


def spark_init(name: str) -> SparkSession:
    """Метод создает Spark сессию."""

    try:
        spark_jars_packages = ','.join([
            'org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0',
            'org.postgresql:postgresql:42.4.0'
        ])

        session = (SparkSession.builder
                               .appName(name)
                               .config('spark.sql.session.timeZone', 'UTC')
                               .config('spark.jars.packages', spark_jars_packages)
                               .getOrCreate())

        logging.info(f'Spark сессия "{name}" успешно создана!')
        return session

    except Exception as e:
        logging.exception(f'Ошибка при создании Spark сессии: {e}')
        raise


def read_restaurant_stream(spark: SparkSession) -> DataFrame:
    """Метод читает из Kafka сообщения с акциями от ресторанов."""

    try:
        load_df = (spark.readStream
                        .format('kafka')
                        .options(**kafka_security_options)
                        .option('subscribe', topic_name_in)
                        .load())

        # Определяем схему входного сообщения для json.
        incoming_message_schema = StructType(
            [
                StructField('restaurant_id', StringType(), False),
                StructField('adv_campaign_id', StringType(), True),
                StructField('adv_campaign_content', StringType(), True),
                StructField('adv_campaign_owner', StringType(), True),
                StructField('adv_campaign_owner_contact', StringType(), True),
                # Время начала/окончания акции представлено в формате Unix time, по этому "IntegerType".
                StructField('adv_campaign_datetime_start', IntegerType(), True),
                StructField('adv_campaign_datetime_end', IntegerType(), True),
                StructField('datetime_created', IntegerType(), True)
            ]
        )

        # Десериализуем из value сообщения json и фильтруем по времени старта и окончания акции.
        transform_df = load_df.select(
            F.from_json(F.col('value').cast('string'),
                        incoming_message_schema).alias('parsed_value')
        )

        filtered_read_stream_df = transform_df \
            .select(
                'parsed_value.restaurant_id',
                'parsed_value.adv_campaign_id',
                'parsed_value.adv_campaign_content',
                'parsed_value.adv_campaign_owner',
                'parsed_value.adv_campaign_owner_contact',
                'parsed_value.adv_campaign_datetime_start',
                'parsed_value.adv_campaign_datetime_end',
                'parsed_value.datetime_created') \
            .where((F.unix_timestamp(F.current_timestamp()) >= F.col('parsed_value.adv_campaign_datetime_start')) &
                   (F.unix_timestamp(F.current_timestamp()) <= F.col('parsed_value.adv_campaign_datetime_end')))

        logging.info('Данные из Kafka успешно обработаны!')
        return filtered_read_stream_df

    except Exception as e:
        logging.exception(f'Ошибка при чтении данных из Kafka: {e}')
        raise


def read_subscribers_restaurant(spark: SparkSession) -> DataFrame:
    """Метод выгружает данные из PostgreSQL по всем пользователям с подпиской на рестораны."""

    try:
        subscribers_restaurant = spark.read \
                                    .format('jdbc') \
                                    .options(**postgresql_read_security_options) \
                                    .load()

        logging.info(f'Данные из PostgreSQL успешно выгружены!')
        return subscribers_restaurant

    except Exception as e:
        logging.exception(f'Ошибка при выгрузке данных из PostgreSQL: {e}')
        raise


def join(restaurant: DataFrame, subscribers: DataFrame) -> DataFrame:
    """Метод производит join с данными из Kafka и PostgreSQL."""

    try:
        # Производим join и добавляем время создания события.
        result = restaurant  \
            .join(subscribers, ['restaurant_id'], 'inner') \
            .withColumn(
                'trigger_datetime_created',
                F.unix_timestamp(F.current_timestamp()).cast('long')) \
            .drop('id')

        logging.info(f'Join данных из Kafka и PostgreSQL прошел успешно!')
        return result

    except Exception as e:
        logging.exception(f'Ошибка при join данных из Kafka и PostgreSQL: {e}')
        raise


def foreach_batch_function(df: DataFrame, epoch_id: int) -> None:
    """Метод для записи данных в 2 targets: PostgreSQL для фидбэков и Kafka для триггеров."""

    try:
        logging.info(f'Обработка данных в батче № {epoch_id} началась.')

        # Cохраняем DataFrame в памяти.
        df.persist(StorageLevel.MEMORY_AND_DISK)

        # Записываем DataFrame в PostgreSQL с полем "feedback".
        df_with_feedback = df.withColumn('feedback', F.lit(''))
        df_with_feedback.write \
                        .format('jdbc') \
                        .options(**postgresql_write_security_options) \
                        .mode('append') \
                        .save()

        logging.info(f'Данные из батча № {epoch_id} успешно загружены в PostgreSQL!')

        # Создаём DataFrame для отправки в Kafka. Сериализация в json.
        df_json = df.select(F.to_json(
            F.struct(
                'restaurant_id',
                'adv_campaign_id',
                'adv_campaign_content',
                'adv_campaign_owner',
                'adv_campaign_owner_contact',
                'adv_campaign_datetime_start',
                'adv_campaign_datetime_end',
                'datetime_created',
                'trigger_datetime_created'
                )
            ).alias('value')
        )

        # Отправляем сообщения в результирующий топик Kafka без поля "feedback".
        df_json.write \
            .format('kafka') \
            .options(**kafka_security_options) \
            .option('topic', topic_name_out) \
            .save()

        logging.info(f'Данные из батча № {epoch_id} успешно загружены в Kafka!')

    except Exception as e:
        logging.exception(f'Ошибка при обработке батча № {epoch_id}: {e}')
        raise

    finally:
        # Очищаем память от DataFrame.
        df.unpersist()

        logging.info('DataFrame удален из памяти!')


if __name__ == "__main__":
    spark_session = spark_init('Restaurant_Subscribe_Streaming_Service')
    restaurant_stream = read_restaurant_stream(spark_session)
    subscribers_restaurant_df = read_subscribers_restaurant(spark_session)
    result_df = join(restaurant_stream, subscribers_restaurant_df)
    query = result_df.writeStream \
                     .foreachBatch(foreach_batch_function) \
                     .option('checkpointLocation', query_checkpoint) \
                     .outputMode('append') \
                     .trigger(processingTime='60 seconds') \
                     .start() \
                     .awaitTermination()
