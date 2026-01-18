# Build 
- change port from 9010 to 9011 
- create .jar using mvn clean install
- ran app using java -jar target\networking-0.0.1-SNAPSHOT.jar
- wrote dockerfile to deploy the same app
- re-route port from 8012 to 9012 in dockerfile.<p> port mapping done via -p [desired port]:[existing port in config] </p> 

