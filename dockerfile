# Java 8 runtime image
FROM eclipse-temurin:8-jre

WORKDIR /app

# Copy your jar into the image
# Rename your jar to app.jar OR change this line to match your jar name
COPY /target/sample-spring-boot-crud-example-with-h2-2.0.0-SNAPSHOT.jar /app/app.jar

# App listens on 9011
EXPOSE 8082

# Option A: run jar as-is (use this if your app already listens on 9008)
ENTRYPOINT ["java", "-jar", "/app/app.jar"]

# Option B (Spring Boot): force port 9011
# ENTRYPOINT ["java","-jar","/app/app.jar","--server.port=9008"]