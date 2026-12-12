# Bank Fraud Detection and Banking Microservices Project

A Java/Spring Boot microservices-based banking application demonstrating account management, money transfers, Razorpay payments, fraud detection, Kafka event processing, Redis caching, MySQL persistence, and API gateway rate limiting.

## Architecture

```text
Client
  |
  v
API Gateway :8080
  |-- /api/v1/accounts/**    --> Account Service :8081
  |-- /api/v1/transactions/**--> Transaction Service :8082
  `-- /api/v1/payments/**    --> Payment Service :8083
                                      |
                                      v
                           Redis | Kafka | MySQL
                                      |
                  Fraud Detection :8084
                  Notification Service :8085
```

## Services

| Service | Port | Responsibility |
|---|---:|---|
| API Gateway | 8080 | Routes requests and applies Redis-based rate limiting |
| Account Service | 8081 | Creates and manages accounts and balances |
| Transaction Service | 8082 | Processes transfers and implements SAGA compensation |
| Payment Service | 8083 | Creates Razorpay orders and processes webhooks |
| Fraud Detection Service | 8084 | Checks transaction velocity, amount, and balance |
| Notification Service | 8085 | Generates notification alerts and OTP logs |

## Technologies

- Java 17
- Spring Boot 4.1.1
- Spring Cloud Gateway 2025.1.3
- Spring Data JPA
- Spring Data Redis
- Spring Kafka
- OpenFeign
- Apache Kafka and ZooKeeper
- Redis
- MySQL 8
- Razorpay Java SDK
- Lombok
- Maven
- Docker and Docker Compose
- Spring Boot Actuator

## Prerequisites

- Java 17
- Maven or the included Maven Wrapper
- Docker Desktop
- A Razorpay account and test API credentials
- Windows Command Prompt or PowerShell

## Infrastructure Setup

Start Redis, MySQL, ZooKeeper, and Kafka:

```cmd
docker compose up -d
```

### Included infrastructure

| Component | Address |
|---|---|
| MySQL | `localhost:3306` |
| Redis | `localhost:6379` |
| Kafka | `localhost:9092` |
| ZooKeeper | `2181` |

The MySQL container uses the root password `ujjwal18`. Application databases are created automatically.

## Configuration

The services use the `prod` Spring profile by default. The production configuration uses environment variables:

- `DB_URL`
- `DB_USERNAME`
- `DB_PASSWORD`
- `RAZORPAY_KEY_ID`
- `RAZORPAY_KEY_SECRET`
- `RAZORPAY_WEBHOOK_SECRET`

The development profiles use:

- MySQL at `localhost:3306`
- Kafka at `localhost:9092`
- Username `root`
- Password `ujjwal18`
- Separate databases: `accountdb`, `transactiondb`, and `paymentdb`

The transaction, fraud detection, and API gateway development configurations currently set Redis to the hostname `redis`. When running these services directly on Windows, override it for each JVM:

```cmd
set SPRING_DATA_REDIS_HOST=localhost
set SPRING_DATA_REDIS_PORT=6379
```

Update the Razorpay placeholders in `payment-service/src/main/resources/application-dev.yaml` before testing payments. The production profile reads `RAZORPAY_KEY_ID`, `RAZORPAY_KEY_SECRET`, and `RAZORPAY_WEBHOOK_SECRET`; the webhook secret property is named `webhook-secert` in the YAML and is not used for signature verification in the current payment implementation.

## Build the Services

Run this command in each service directory:

```cmd
mvnw.cmd clean package
```

Or build all services from separate Command Prompt windows:

```cmd
cd account-service && mvnw.cmd clean package
cd ..\transaction-service && mvnw.cmd clean package
cd ..\payment-service && mvnw.cmd clean package
cd ..\fraud-detection-service && mvnw.cmd clean package
cd ..\notification-service && mvnw.cmd clean package
cd ..\api-gateway && mvnw.cmd clean package
```

## Running Locally

Start infrastructure:

```cmd
docker compose up -d
```

Run the services in separate terminals:

```cmd
cd account-service && mvnw.cmd spring-boot:run
cd transaction-service && mvnw.cmd spring-boot:run
cd payment-service && mvnw.cmd spring-boot:run
cd fraud-detection-service && mvnw.cmd spring-boot:run
cd notification-service && mvnw.cmd spring-boot:run
cd api-gateway && mvnw.cmd spring-boot:run
```

To explicitly activate the development profile:

```cmd
mvnw.cmd spring-boot:run -Dspring-boot.run.profiles=dev
```

## API Gateway

The gateway listens on port `8080`:

- Accounts: `http://localhost:8080/api/v1/accounts`
- Transactions: `http://localhost:8080/api/v1/transactions`
- Payments: `http://localhost:8080/api/v1/payments`

### Gateway rate limits

| Route | Replenish Rate | Burst Capacity |
|---|---:|---:|
| Accounts | 10 | 20 |
| Transactions | 10 | 20 |
| Payments | 5 | 10 |

Rate limiting is resolved using the client's IP address.

## Account API

### Create account

```http
POST /api/v1/accounts/create
Content-Type: application/json
```

```json
{
  "accountHolderName": "John Doe",
  "email": "john@example.com",
  "phoneNumber": "9876543210",
  "accountType": "SAVINGS",
  "initialDeposit": 50000
}
```

Supported account types:

- `SAVINGS`
- `CURRENT`
- `FIXED_DEPOSIT`

### Account endpoints

| Method | Endpoint | Description |
|---|---|---|
| POST | `/api/v1/accounts/create` | Create an account |
| GET | `/api/v1/accounts/getAccount/{accountNumber}` | Get account details |
| GET | `/api/v1/accounts/getBalance/{accountNumber}` | Get account balance |
| PUT | `/api/v1/accounts/blockAccount/{accountNumber}` | Block an account |
| PUT | `/api/v1/accounts/deductBalance/{accountNumber}?amount=1000` | Deduct a sender balance |
| PUT | `/api/v1/accounts/creditBalance/{accountNumber}?amount=1000` | Credit an account |

## Transaction API

### Initiate transfer

```http
POST /api/v1/transactions/transfer
Content-Type: application/json
```

```json
{
  "senderAccountNumber": "123456789012",
  "receiverAccountNumber": "987654321098",
  "amount": 2500,
  "description": "Monthly transfer"
}
```

### Transaction endpoints

| Method | Endpoint | Description |
|---|---|---|
| POST | `/api/v1/transactions/transfer` | Start a transfer |
| GET | `/api/v1/transactions/{transactionId}` | Get transaction details |
| GET | `/api/v1/transactions/account/{accountNumber}` | Get sender transaction history |
| POST | `/api/v1/transactions/verify-otp/{transactionId}?otp=123456` | Verify a transaction OTP |

### Transaction statuses

- `PENDING`
- `PROCESSING`
- `PENDING_VERIFICATION`
- `COMPLETED`
- `FLAGGED`
- `FAILED`

## Transfer and Fraud Flow

1. The transaction service deducts the sender's balance through OpenFeign.
2. The transaction is persisted as `PROCESSING`.
3. A `transaction.initiated` Kafka event is published.
4. The fraud service evaluates:
   - Number of transactions within 60 seconds
   - Unusually large amounts compared with the running average
   - Transfers exceeding 90% of the sender's balance
5. A clean transaction publishes `fraud.check.clean` and completes.
6. A suspicious transaction:
   - Publishes `verification.required`
   - Generates a six-digit OTP
   - Stores the OTP in Redis for five minutes
   - Updates the transaction to `PENDING_VERIFICATION`
7. The caller verifies the OTP.
8. A correct OTP completes the transaction and credits the receiver.
9. An expired or incorrect OTP triggers compensation:
   - The sender is refunded
   - The transaction becomes `FLAGGED`
   - An incorrect OTP also publishes `fraud.detected`

## Payment API

### Create a Razorpay payment order

```http
POST /api/v1/payments/create-order
Content-Type: application/json
```

```json
{
  "accountNumber": "123456789012",
  "amount": 1500,
  "description": "Account recharge"
}
```

### Razorpay webhook

```http
POST /api/v1/payments/handle-webhook
Content-Type: application/json
```

Configure this endpoint in Razorpay and use your Razorpay webhook secret. The service handles:

- `payment.captured`
- `payment.failed`

Webhook payload signatures are not currently verified.

## Kafka Topics

| Topic | Producer | Consumer |
|---|---|---|
| `transaction.initiated` | Transaction | Fraud Detection |
| `fraud.check.clean` | Fraud Detection | Transaction |
| `verification.required` | Fraud Detection | Transaction |
| `transaction.otp.generated` | Transaction | Notification |
| `transaction.completed` | Transaction | Account and Notification |
| `fraud.detected` | Transaction | Account and Notification |
| `transaction.refunded` | Transaction | Notification |
| `payment.completed` | Payment | Notification |
| `payment.failed` | Payment | Notification |

## Redis Usage

- OTP storage: `verification:otp:{transactionId}`
- Transaction velocity: `fraud:velocity:{accountNumber}`
- Running average amount: `fraud:avg_amount:{accountNumber}`
- API gateway rate limiting state

## Actuator Endpoints

The services expose health and info endpoints:

```text
http://localhost:8080/actuator/health
http://localhost:8081/actuator/health
http://localhost:8082/actuator/health
http://localhost:8083/actuator/health
http://localhost:8084/actuator/health
http://localhost:8085/actuator/health
```

The API gateway additionally exposes the gateway actuator endpoint.

## Docker

Build JARs before building Docker images because the Dockerfiles copy pre-built JAR files from each service's `target` directory.

Example:

```cmd
cd account-service
mvnw.cmd clean package
docker build -t account-service .
```

Stop infrastructure:

```cmd
docker compose down
```

To remove the persisted MySQL volume:

```cmd
docker compose down -v
```

## Testing

Run the context tests for all services:

```cmd
cd account-service && mvnw.cmd test
cd ..\transaction-service && mvnw.cmd test
cd ..\payment-service && mvnw.cmd test
cd ..\fraud-detection-service && mvnw.cmd test
cd ..\notification-service && mvnw.cmd test
cd ..\api-gateway && mvnw.cmd test
```

## Current Implementation Notes

- Notifications are currently written to application logs; SMTP configuration is not implemented in the service flow.
- Kafka and Redis hostnames use Docker service names in production profiles.
- Redis hosts in some development profiles use `redis` instead of `localhost`; use `SPRING_DATA_REDIS_HOST=localhost` when starting services directly on Windows.
- Webhook signature verification is not currently implemented.
- The project does not include authentication or authorization.
- Docker Compose starts only infrastructure services, not the Spring Boot applications.
- The fraud amount rule first stores a transaction amount as the baseline and checks later transactions against five times that running average.
- The notification and payment event payloads should be validated before production use.
- Database credentials and Razorpay credentials should be managed with environment variables or a secrets manager in production.
```