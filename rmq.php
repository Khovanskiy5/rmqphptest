<?php
require_once __DIR__ . '/vendor/autoload.php';
use PhpAmqpLib\Connection\AMQPStreamConnection;
use PhpAmqpLib\Message\AMQPMessage;

// Конфигурационные параметры
const RABBIT_HOST = 'localhost';
const RABBIT_PORT = 5672;
const RABBIT_USER = 'testrmq';
const RABBIT_PASS = 'testrmq';
const RABBIT_VHOST = '/';

class RabbitMQTimeoutException extends Exception {}

class RabbitMQTester
{
    private $connection;
    private $channel;
    private $queueName = 'test_queue';
    private $exchangeName = 'test_exchange';
    private $messageCount = 1000; // уменьшено с 10000 до 1000
    private $messageSize = 1024 * 10; // 10KB
    private $timeout = 3; // 3 секунды таймаут
    private $initTestCount = 1000; // уменьшено с 10000 до 1000

    /**
     * Создает соединение и канал
     * @throws RabbitMQTimeoutException
     * @throws Exception
     */
    private function createConnection(): AMQPStreamConnection
    {
        $start = microtime(true);

        $connection = new AMQPStreamConnection(
            RABBIT_HOST,
            RABBIT_PORT,
            RABBIT_USER,
            RABBIT_PASS,
            RABBIT_VHOST,
            false,
            'AMQPLAIN',
            null,
            'en_US',
            $this->timeout, // connect timeout
            $this->timeout // read_write timeout
        );

        $time = microtime(true) - $start;
        if ($time > $this->timeout) {
            throw new RabbitMQTimeoutException("Создание соединения заняло слишком много времени: " . round($time, 2) . " сек");
        }

        return $connection;
    }

    /**
     * Инициализирует очередь и exchange
     * @throws RabbitMQTimeoutException
     */
    private function initQueueAndExchange($channel): void
    {
        $start = microtime(true);

        $channel->queue_declare($this->queueName, false, true, false, false);
        $channel->exchange_declare($this->exchangeName, 'direct', false, true, false);
        $channel->queue_bind($this->queueName, $this->exchangeName);

        $time = microtime(true) - $start;
        if ($time > $this->timeout) {
            throw new RabbitMQTimeoutException("Инициализация очереди и exchange заняла слишком много времени: " . round($time, 2) . " сек");
        }
    }

    /**
     * Тест многократной инициализации соединения
     * @throws RabbitMQTimeoutException
     */
    public function testInitialization()
    {
        echo "\n=== Тест инициализации соединения (".$this->initTestCount." раз) ===\n";
        $totalTime = 0;
        $minTime = PHP_FLOAT_MAX;
        $maxTime = 0;
        $successCount = 0;

        for ($i = 0; $i < $this->initTestCount; $i++) {
            $start = microtime(true);

            try {
                $connection = $this->createConnection();
                $channel = $connection->channel();
                $this->initQueueAndExchange($channel);

                $time = microtime(true) - $start;
                $totalTime += $time;
                $minTime = min($minTime, $time);
                $maxTime = max($maxTime, $time);
                $successCount++;

                $channel->close();
                $connection->close();

                if ($time > $this->timeout) {
                    throw new RabbitMQTimeoutException("Инициализация #$i заняла слишком много времени: " . round($time, 2) . " сек");
                }

            } catch (Exception $e) {
                echo "Ошибка при инициализации #$i: " . $e->getMessage() . "\n";
                continue;
            }
        }

        if ($successCount === 0) {
            throw new RabbitMQTimeoutException("Все попытки инициализации завершились ошибкой");
        }

        $avgTime = $totalTime / $successCount;
        echo "Успешных соединений: $successCount из ".$this->initTestCount."\n";
        echo "Общее время: " . round($totalTime * 1000, 2) . " мс\n";
        echo "Среднее время: " . round($avgTime * 1000, 2) . " мс\n";
        echo "Минимальное время: " . round($minTime * 1000, 2) . " мс\n";
        echo "Максимальное время: " . round($maxTime * 1000, 2) . " мс\n";
    }

    public function __construct()
    {
        echo "\nИнициализация соединения с RabbitMQ...\n";
        $start = microtime(true);
        $this->connection = $this->createConnection();
        $this->channel = $this->connection->channel();
        $this->initQueueAndExchange($this->channel);
        $time = microtime(true) - $start;
        echo "Инициализация завершена успешно за " . round($time * 1000, 2) . " мс\n";
    }

    /**
     * @throws RabbitMQTimeoutException
     */
    public function testSendMessages()
    {
        $message = str_repeat('a', $this->messageSize);

        echo "\n=== Тест отправки сообщений ===\n";
        echo "Отправка $this->messageCount сообщений по $this->messageSize байт...\n";
        $start = microtime(true);

        for ($i = 0; $i < $this->messageCount; $i++) {
            $msgStart = microtime(true);

            $msg = new AMQPMessage($message, ['delivery_mode' => AMQPMessage::DELIVERY_MODE_PERSISTENT]);
            $this->channel->basic_publish($msg, $this->exchangeName);

            $msgTime = microtime(true) - $msgStart;
            if ($msgTime > $this->timeout) {
                throw new RabbitMQTimeoutException("Отправка сообщения #$i заняла слишком много времени: " . round($msgTime, 2) . " сек");
            }
        }

        $totalTime = microtime(true) - $start;
        if ($totalTime > $this->timeout) {
            throw new RabbitMQTimeoutException("Общее время отправки заняло слишком много времени: " . round($totalTime, 2) . " сек");
        }

        $avg = $totalTime * 1000 / $this->messageCount;
        echo "Отправлено $this->messageCount сообщений за " . round($totalTime * 1000, 2) . " мс\n";
        echo "Среднее время на сообщение: " . round($avg, 2) . " мс\n";
        echo "Пропускная способность: " . round($this->messageCount / $totalTime, 2) . " сообщ/сек\n";
    }

    /**
     * @throws RabbitMQTimeoutException
     */
    public function testReceiveMessages()
    {
        $received = 0;
        $start = null;
        $lastMessageTime = null;

        $callback = function ($msg) use (&$received, &$start, &$lastMessageTime) {
            try {
                $now = microtime(true);

                if ($received === 0) {
                    $start = $now;
                } else {
                    $timeSinceLast = $now - $lastMessageTime;
                    if ($timeSinceLast > $this->timeout) {
                        throw new RabbitMQTimeoutException("Интервал между сообщениями слишком большой: " . round($timeSinceLast, 2) . " сек");
                    }
                }

                $received++;
                $lastMessageTime = $now;

                if ($received === $this->messageCount) {
                    $totalTime = $now - $start;
                    if ($totalTime > $this->timeout) {
                        throw new RabbitMQTimeoutException("Общее время получения заняло слишком много времени: " . round($totalTime, 2) . " сек");
                    }

                    $avg = $totalTime * 1000 / $this->messageCount;
                    echo "\n=== Тест получения сообщений ===\n";
                    echo "Получено $this->messageCount сообщений за " . round($totalTime * 1000, 2) . " мс\n";
                    echo "Среднее время на сообщение: " . round($avg, 2) . " мс\n";
                    echo "Пропускная способность: " . round($this->messageCount / $totalTime, 2) . " сообщ/сек\n";

                    $msg->delivery_info['channel']->basic_cancel($msg->delivery_info['consumer_tag']);
                }
            } catch (Exception $e) {
                $msg->delivery_info['channel']->basic_cancel($msg->delivery_info['consumer_tag']);
                throw $e;
            }
        };

        echo "\nОжидание сообщений...\n";
        $this->channel->basic_consume($this->queueName, '', false, true, false, false, $callback);

        $lastActivity = microtime(true);
        while (count($this->channel->callbacks)) {
            try {
                $this->channel->wait(null, false, $this->timeout);

                if (microtime(true) - $lastActivity > $this->timeout) {
                    throw new RabbitMQTimeoutException("Превышен таймаут ожидания сообщений");
                }

                if ($received > 0) {
                    $lastActivity = microtime(true);
                }
            } catch (PhpAmqpLib\Exception\AMQPTimeoutException $e) {
                throw new RabbitMQTimeoutException("Превышен таймаут ожидания сообщений");
            }
        }
    }

    /**
     * @throws RabbitMQTimeoutException
     */
    public function cleanup()
    {
        $start = microtime(true);
        $this->channel->queue_delete($this->queueName);
        $this->channel->exchange_delete($this->exchangeName);
        $this->channel->close();
        try {
            $this->connection->close();
        } catch (Exception $e) {
            throw new RuntimeException($e->getMessage());
        }

        $time = microtime(true) - $start;
        if ($time > $this->timeout) {
            throw new RabbitMQTimeoutException("Очистка заняла слишком много времени: " . round($time, 2) . " сек");
        }
        echo "\nРесурсы очищены\n";
    }
}

// Использование
try {
    $tester = new RabbitMQTester();

    // тестируем инициализацию
    $tester->testInitialization();

    // тестируем отправку
    $tester->testSendMessages();

    // тестируем получение
    $tester->testReceiveMessages();

    // чистим
    $tester->cleanup();
    echo "\n=== Тестирование завершено успешно! ===\n";
} catch (RabbitMQTimeoutException $e) {
    echo "\nОШИБКА ТАЙМАУТА: " . $e->getMessage() . "\n";
    exit(1);
} catch (Exception $e) {
    echo "\nОШИБКА: " . $e->getMessage() . "\n";
    exit(1);
}