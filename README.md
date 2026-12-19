# CamelPlayground

A learning playground for [Apache Camel](https://camel.apache.org/) on Spring Boot.

## Stack

- Java 21
- Spring Boot 4.2
- Camel Spring Boot 4.24
- Maven, GitHub Actions

## Build and run

```bash
mvn verify            # compile and run the tests
mvn spring-boot:run   # start the app; a heartbeat is logged every 5 seconds
```

Change the heartbeat interval with `--heartbeat.period=<millis>` or in `src/main/resources/application.yml`.

## Layout

- `routes/HeartbeatRoute` – a timer route that logs a heartbeat.
- `HeartbeatRouteTest` – swaps the timer for `direct:tick` with AdviceWith and checks the log endpoint via a mock.
- `HeartbeatTimerTest` – lets the real timer run at a fast period to check end-to-end wiring.
