FROM quay.io/keycloak/keycloak:26.6.4

COPY keycloak-kafka-listener/target/keycloak-kafka-listener.jar /opt/keycloak/providers/keycloak-kafka-listener.jar

RUN /opt/keycloak/bin/kc.sh build
