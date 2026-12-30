FROM maven:3.9-eclipse-temurin-21 AS build
ARG SERVICE
WORKDIR /app
COPY pom.xml .
COPY contracts contracts
COPY services services
RUN mvn -B -q -pl services/$SERVICE -am package -DskipTests
RUN cp services/$SERVICE/target/*.jar /app.jar

FROM eclipse-temurin:21-jre
COPY --from=build /app.jar /app.jar
ENTRYPOINT ["java","-jar","/app.jar"]
