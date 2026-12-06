FROM confluentinc/cp-kafka-connect:7.8.0

USER root
RUN confluent-hub install --no-prompt confluentinc/kafka-connect-jdbc:10.7.4
COPY lib/postgresql-42.7.4.jar /tmp/postgresql-42.7.4.jar
RUN dest="$(find /usr/share/confluent-hub-components -type d -name lib | head -n 1)" \
    && test -n "$dest" \
    && cp /tmp/postgresql-42.7.4.jar "$dest/postgresql-42.7.4.jar" \
    && chown -R appuser:appuser /usr/share/confluent-hub-components
USER appuser
