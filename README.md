# Reactive WebFlux Demo - Complete Spring WebFlux Learning Project

A comprehensive demonstration of Spring WebFlux and Project Reactor concepts, showcasing reactive programming patterns, real-time communication, database access, security, testing, and observability.

## 🚀 Overview

This project serves as a complete learning resource for Spring WebFlux and reactive programming. It demonstrates every major concept with working implementations, inline documentation, and practical examples.

### Key Features Demonstrated

- ✅ **Reactive Programming Basics** - Mono/Flux operations, operators, error handling
- ✅ **Spring WebFlux** - Annotated controllers, functional endpoints, routing
- ✅ **Reactive Databases** - R2DBC (PostgreSQL), Reactive MongoDB
- ✅ **Reactive HTTP Clients** - WebClient with error handling and streaming
- ✅ **Real-time Communication** - Server-Sent Events, WebSocket, RSocket
- ✅ **Error Handling** - Global exception handling, Reactor error operators
- ✅ **Security** - JWT authentication, Spring Security for WebFlux
- ✅ **Testing** - Unit tests (StepVerifier), integration tests (WebTestClient)
- ✅ **Observability** - Metrics, logging, performance monitoring
- ✅ **Advanced Features** - Blocking-reactive bridging, GraphQL

## 📋 Prerequisites

- Java 17 or higher
- Maven 3.6+
- PostgreSQL (optional, for R2DBC demos)
- MongoDB (optional, for reactive MongoDB demos)

## 🛠️ Quick Start

1. **Clone and build:**
   ```bash
   git clone <repository-url>
   cd reactive-webflux-demo
   mvn clean install
   ```

2. **Run the application:**
   ```bash
   mvn spring-boot:run
   ```

3. **Access the application:**
   - Main API: http://localhost:8080/api
   - Actuator endpoints: http://localhost:8080/actuator
   - GraphQL playground: http://localhost:8080/graphql

## 📚 Learning Sections

### 1. Reactive Programming Basics

**Endpoints:** `/reactor/*`

Demonstrates fundamental Project Reactor concepts:

```bash
# Mono operations (single value)
curl http://localhost:8080/api/reactor/mono

# Flux operations (multiple values)
curl http://localhost:8080/api/reactor/flux

# Advanced operators
curl http://localhost:8080/api/reactor/flatmap
curl http://localhost:8080/api/reactor/zip
curl http://localhost:8080/api/reactor/merge
```

**Key Concepts:**
- `Mono<T>` - 0 or 1 element reactive stream
- `Flux<T>` - 0 to N elements reactive stream
- Transformation operators: `map()`, `flatMap()`, `filter()`
- Combination operators: `zip()`, `merge()`, `concat()`
- Error handling: `onErrorReturn()`, `onErrorResume()`, `onErrorContinue()`
- Schedulers: `parallel()`, `boundedElastic()`, `single()`

### 2. Spring WebFlux Controllers

**Annotated Controllers:** `/orders/*`
**Functional Endpoints:** `/functional/*`

```bash
# RESTful CRUD operations
curl -X GET http://localhost:8080/api/orders
curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{"userId":"user1","productName":"Laptop","price":1200.00}'

# Functional endpoints
curl http://localhost:8080/api/functional/products
```

**Key Concepts:**
- `@RestController` with reactive return types
- Router functions and handler functions
- Request/response handling
- Content negotiation
- Path variables, query parameters, request body

### 3. Reactive Database Access

**PostgreSQL (R2DBC):** `/users/postgres/*`
**MongoDB (Reactive):** `/users/mongo/*`

```bash
# PostgreSQL operations
curl http://localhost:8080/api/users/postgres

# MongoDB operations
curl http://localhost:8080/api/users/mongo

# Database statistics
curl http://localhost:8080/api/users/stats
```

**Key Concepts:**
- Reactive repositories with `ReactiveCrudRepository`
- Custom query methods
- Streaming database queries
- Transaction management
- Dual-write patterns across databases

### 4. Reactive HTTP Clients

**WebClient Demos:** `/webclient/*`

```bash
# Basic HTTP requests
curl "http://localhost:8080/api/webclient/basic?url=https://httpbin.org/get"

# Error handling and retry
curl "http://localhost:8080/api/webclient/retry?url=https://httpbin.org/status/500"

# Streaming responses
curl "http://localhost:8080/api/webclient/stream?url=https://httpbin.org/stream/10"
```

**Key Concepts:**
- `WebClient` configuration and usage
- Error handling and retry patterns
- Request/response streaming
- Authentication patterns
- Timeout and connection management

### 5. Real-time Communication

**Server-Sent Events:** `/sse/*`
**WebSocket:** `/ws/*`
**RSocket:** `/rsocket/*`

```bash
# SSE stock prices
curl http://localhost:8080/api/sse/stocks

# SSE chat messages
curl http://localhost:8080/api/sse/chat/global

# WebSocket connection (requires WebSocket client)
# Use browser developer tools or tools like wscat
```

**Key Concepts:**
- Server-Sent Events for push notifications
- WebSocket for bidirectional communication
- RSocket for reactive messaging
- Broadcasting and room-based messaging
- Real-time data streaming

### 6. Error Handling

**Global Error Handling:** `@ControllerAdvice`
**Reactor Error Operators:** `/error-handling/*`

```bash
# Test different error handling patterns
curl "http://localhost:8080/api/error-handling/on-error-return?input=error"
curl "http://localhost:8080/api/error-handling/on-error-resume?input=error"
curl "http://localhost:8080/api/error-handling/complex?inputs=good1,bad1,good2"
```

**Key Concepts:**
- Global exception handling with `@ControllerAdvice`
- Reactor error operators: `onErrorReturn()`, `onErrorResume()`, `onErrorContinue()`
- Custom exception classes
- Error response formatting
- Logging and monitoring errors

### 7. Security

**Authentication:** `/auth/*`
**JWT Tokens:** Bearer token authentication

```bash
# Login to get JWT token
curl -X POST http://localhost:8080/api/auth/login \
  -H "Content-Type: application/json" \
  -d '{"username":"admin","password":"admin123"}'

# Use JWT token for authenticated requests
curl -H "Authorization: Bearer YOUR_JWT_TOKEN" \
  http://localhost:8080/api/auth/me
```

**Key Concepts:**
- JWT authentication and authorization
- Spring Security for WebFlux
- Role-based access control
- Custom authentication providers
- Security context management

### 8. Testing

**Unit Tests:** `StepVerifier` for reactive streams
**Integration Tests:** `WebTestClient` for endpoints
**Test Files:** `*Test.java`, `*Tests.java`

```bash
# Run tests
mvn test

# Run specific test class
mvn test -Dtest=ReactorDemoServiceTest
```

**Key Concepts:**
- `StepVerifier` for testing reactive streams
- `WebTestClient` for testing WebFlux endpoints
- Mocking reactive dependencies
- Testing error scenarios
- Integration testing patterns

### 9. Observability

**Metrics:** `/actuator/metrics`
**Logging:** Application logs with reactive pipeline logging
**Performance:** `/observability/*`

```bash
# Application metrics
curl http://localhost:8080/api/actuator/metrics

# Custom reactive metrics
curl http://localhost:8080/api/observability/metrics?items=test1,test2,test3

# Performance monitoring
curl http://localhost:8080/api/observability/performance?input=test
```

**Key Concepts:**
- Micrometer metrics integration
- Reactive pipeline logging with `log()`
- Checkpointing for debugging with `checkpoint()`
- Custom metrics and gauges
- Performance monitoring and timing

### 10. Advanced Features

**Blocking-Reactive Bridging:** `/advanced/*`
**GraphQL:** `/graphql`

```bash
# Blocking-reactive bridge patterns
curl "http://localhost:8080/api/advanced/blocking-to-reactive?input=test"
curl "http://localhost:8080/api/advanced/mixed?input=test"

# GraphQL queries (POST request)
curl -X POST http://localhost:8080/api/graphql \
  -H "Content-Type: application/json" \
  -d '{"query":"query{allUsersPostgres{id username email}}"}'
```

**Key Concepts:**
- Converting blocking operations to reactive with `Schedulers.boundedElastic()`
- Mixing reactive and blocking paradigms
- Legacy system integration
- GraphQL over WebFlux
- Complex architecture patterns

## 🔧 Configuration

### Application Properties

Key configuration settings in `application.properties`:

```properties
# Server
server.port=8080
server.servlet.context-path=/api

# Database - PostgreSQL (R2DBC)
spring.r2dbc.url=r2dbc:postgresql://localhost:5432/reactive_demo
spring.r2dbc.username=postgres
spring.r2dbc.password=password

# Database - MongoDB (Reactive)
spring.data.mongodb.uri=mongodb://localhost:27017/reactive_demo

# Security - JWT
jwt.secret=mySecretKey1234567890123456789012345678901234567890
jwt.expiration=86400000

# Observability
management.endpoints.web.exposure.include=*
management.metrics.export.prometheus.enabled=true
```

### Database Setup

**PostgreSQL:**
```sql
CREATE DATABASE reactive_demo;
-- Tables are created automatically via schema.sql
```

**MongoDB:**
```javascript
// MongoDB creates collections automatically
// Default database: reactive_demo
```

## 📊 API Reference

### Core Endpoints Summary

| Category | Endpoint | Description |
|----------|----------|-------------|
| Reactor Basics | `/reactor/*` | Mono/Flux operations, operators |
| WebFlux | `/orders/*` | RESTful CRUD with reactive types |
| Databases | `/users/*` | R2DBC and Reactive MongoDB operations |
| HTTP Client | `/webclient/*` | WebClient demonstrations |
| Real-time | `/sse/*`, `/ws/*` | SSE, WebSocket, RSocket |
| Error Handling | `/error-handling/*` | Reactor error operators |
| Security | `/auth/*` | JWT authentication |
| Observability | `/observability/*` | Metrics, logging, monitoring |
| Advanced | `/advanced/*` | Blocking-reactive bridging |
| GraphQL | `/graphql` | GraphQL endpoint |
| Actuator | `/actuator/*` | Spring Boot monitoring |

## 🧪 Testing Examples

### Unit Testing with StepVerifier

```java
@Test
void testMonoOperations() {
    Mono<String> result = reactorDemoService.demonstrateMonoOperations();

    StepVerifier.create(result)
            .expectNext("Hello Reactive World - Processed by Mono")
            .verifyComplete();
}
```

### Integration Testing with WebTestClient

```java
@Test
void testReactorControllerIntegration() {
    webTestClient.get()
            .uri("/reactor/mono")
            .exchange()
            .expectStatus().isOk()
            .expectBody(String.class)
            .value(s -> s.contains("Processed by Mono"));
}
```

## 📈 Performance Considerations

### Reactive vs Blocking

- **Reactive**: Non-blocking I/O, better resource utilization, handles high concurrency
- **Blocking**: Simpler to understand, but blocks threads, limited concurrency

### Thread Usage Monitoring

Check thread usage with:
```bash
curl http://localhost:8080/api/actuator/metrics/jvm.threads.live
```

### Memory and CPU Metrics

```bash
curl http://localhost:8080/api/actuator/metrics/jvm.memory.used
curl http://localhost:8080/api/actuator/metrics/system.cpu.usage
```

## 🔍 Debugging Reactive Streams

### Using Checkpointing

```java
return Mono.just(input)
        .checkpoint("input-validation")  // Add descriptive checkpoints
        .map(this::validateInput)
        .checkpoint("after-validation")
        .flatMap(this::processAsync);
```

### Logging Reactive Pipelines

```java
return Flux.fromIterable(items)
        .log("processing-items")  // Log at each stage
        .map(this::processItem)
        .log("after-processing");
```

## 🚀 Production Deployment

### Docker Setup

```dockerfile
FROM openjdk:17-jdk-slim
COPY target/*.jar app.jar
EXPOSE 8080
ENTRYPOINT ["java","-jar","/app.jar"]
```

### Health Checks

```bash
# Application health
curl http://localhost:8080/api/actuator/health

# Custom health check
curl http://localhost:8080/api/observability/health-check
```

## 📚 Learning Resources

- [Spring WebFlux Documentation](https://docs.spring.io/spring-framework/docs/current/reference/html/web-reactive.html)
- [Project Reactor Reference](https://projectreactor.io/docs/core/release/reference/)
- [Reactive Programming with RxJava](https://github.com/ReactiveX/RxJava)
- [Spring Security for WebFlux](https://docs.spring.io/spring-security/reference/reactive/)

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Add comprehensive tests
4. Update documentation
5. Submit a pull request

## 📄 License

This project is licensed under the MIT License - see the LICENSE file for details.

---

**Happy Learning!** 🎉

This project demonstrates that Spring WebFlux and reactive programming can handle complex, real-world scenarios while maintaining excellent performance and developer experience. Use it as a reference for building reactive applications with Spring Boot.
