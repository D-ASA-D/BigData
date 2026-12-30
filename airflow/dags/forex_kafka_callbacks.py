import logging


def check_kafka_message(message):
    """Сообщение с повреждённым JSON тоже должно запускать обработку."""
    if message is None or message.error() or not message.value():
        return False

    logging.info(
        "[Triggerer] topic=%s partition=%s offset=%s",
        message.topic(), message.partition(), message.offset(),
    )
    return True


def process_consumed_batch(message):
    """Оператор вызывает функцию для каждого сообщения контрольной пачки."""
    if message.error():
        raise RuntimeError(f"Ошибка чтения Kafka: {message.error()}")

    logging.info(
        "[Consumed] topic=%s partition=%s offset=%s",
        message.topic(), message.partition(), message.offset(),
    )
