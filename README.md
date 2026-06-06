# Exness Trading Platform Clone

This project is a modern, microservices-based trading platform with a React frontend and a Node.js backend. The backend architecture relies on a suite of independent services communicating over Kafka and Redis, storing data in PostgreSQL and TimescaleDB.

## Architecture

- **Frontend:** A React application built with Vite and TypeScript.
- **Backend Services:**
  - `api-gateway`: Handles incoming HTTP requests and routing.
  - `auth&wallet-service`: Manages user authentication, sessions, and wallet balances.
  - `bot-service`: Automates trading or simulates market activity.
  - `matching-service`: The core engine that matches bids and asks in the order book.
  - `persistence-service`: Persists order books, wallet snapshots, and trades into the databases (Postgres and TimescaleDB).
  - `stream-service`: Provides real-time updates to clients via WebSockets using Redis Pub/Sub.
  - `trading-service`: Facilitates order placement and interacts with the matching engine via Kafka.

- **Infrastructure:**
  - **Kafka / Zookeeper:** Message broker for high-throughput, decoupled communication between services.
  - **Redis:** Used for real-time pub/sub (streams) and caching.
  - **PostgreSQL:** Primary database for user data, wallet snapshots, and order book snapshots.
  - **TimescaleDB:** Time-series database optimized for storing high-frequency trade data.

## Prerequisites

- Node.js (v18+ recommended)
- Docker and Docker Compose (for running infrastructure)
- npm or yarn

## Getting Started

### 1. Setup Environment Variables

Copy the example environment file to `.env` in the root directory:

```bash
cp .env.example .env
```

Review the `.env` file and adjust the values if necessary. The default values are configured to work out-of-the-box with the provided Docker Compose setup.

### 2. Start the Infrastructure

The required databases and message brokers (PostgreSQL, TimescaleDB, Redis, Kafka, Zookeeper) are containerized. From the `Backend` directory, start the infrastructure:

```bash
cd Backend
docker-compose up -d
```

### 3. Run Backend Services

Install dependencies and start the backend services.

```bash
cd Backend
npm install
# Start your required services (see package.json for specific scripts if available)
```

### 4. Run Frontend

In a separate terminal, start the Vite development server:

```bash
cd Frontend
npm install
npm run dev
```

The frontend will be available at `http://localhost:3000` (or the port specified in your Vite config).

## Security

- Never commit the `.env` file to version control. It is already added to `.gitignore`.
- Ensure all production secrets are properly managed and not hardcoded in the source code.

## License

MIT
