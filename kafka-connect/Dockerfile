FROM confluentinc/cp-kafka-connect:7.7.1

RUN confluent-hub install --no-prompt confluentinc/kafka-connect-jdbc:10.8.0

USER root
RUN mkdir -p /usr/share/java/postgresql && \
    curl -L -o /usr/share/java/postgresql/postgresql.jar \
    https://jdbc.postgresql.org/download/postgresql-42.7.4.jar
USER appuser
