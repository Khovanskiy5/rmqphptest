#!/bin/bash
set -e

# Установка прав на .erlang.cookie (если он есть)
[ -f /var/lib/rabbitmq/.erlang.cookie ] && chmod 400 /var/lib/rabbitmq/.erlang.cookie

# Запуск RabbitMQ
if [ -z "$JOIN_CLUSTER_HOST" ]; then
    echo "Starting primary node: $(hostname)"
    exec /usr/local/bin/docker-entrypoint.sh rabbitmq-server
else
    echo "Joining cluster via $JOIN_CLUSTER_HOST"
    /usr/local/bin/docker-entrypoint.sh rabbitmq-server -detached
    sleep 10
    rabbitmqctl await_startup
    rabbitmqctl stop_app
    rabbitmqctl join_cluster "rabbit@$JOIN_CLUSTER_HOST"
    rabbitmqctl start_app
    # Бесконечное ожидание (чтобы контейнер не завершился)
    tail -f /dev/null
fi