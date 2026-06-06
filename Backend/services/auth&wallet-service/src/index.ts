import express from "express";
import nodemailer from "nodemailer";
import { createKafka } from "../../../shared/kafka";
import { createProducer } from "../../../shared/kafka/producer";
import jwt from "jsonwebtoken";
import { pool } from "./db";

const app = express();
const transporter = nodemailer.createTransport({
  service: process.env.SMTP_SERVICE ?? "gmail",
  auth: {
    user: process.env.SMTP_USER,
    pass: process.env.SMTP_PASS,
  },
});
const PERSISTENCE_SERVICE_URL = process.env.PERSISTENCE_SERVICE_URL ?? "http://localhost:4005";
const SECRET_KEY = process.env.JWT_SECRET ?? "dev-secret";

app.use(express.json());

export const kafka = createKafka("trading_service");
const producertemp = createProducer(kafka);
console.log("producer ");

const publisher = async (topic: string, value: any) => {
  const producer = await producertemp;
  await producer.send({
    topic,
    value,
  });
};

async function initAuthDb() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS users (
      id SERIAL PRIMARY KEY,
      email TEXT NOT NULL UNIQUE,
      created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
  `);
}

app.post("/magic-link", async (req, res) => {
  const { email } = req.body;
  if (typeof email !== "string") {
    return res.status(400).json({ error: "Invalid email" });
  }

  const token = jwt.sign({ email }, SECRET_KEY, { expiresIn: "10m" });

    const frontendUrl = process.env.FRONTEND_URL ?? "http://localhost:5173";
    const link = `${frontendUrl}/auth/verify?token=${token}`;

  try {
    await transporter.sendMail({
      from: "no-reply@test.com",
      to: email,
      subject: "Your magic login link",
      text: `Click here: ${link}`,
    });
  } catch (err) {
    console.error(err);
  }

  res.json({
    success: true,
    link,
  });
});

app.get("/verify", async (req, res) => {
  const { token } = req.query;
  if (typeof token !== "string") {
    return res.status(400).json({ error: "Invalid token" });
  }
  try {
    const decoded = jwt.verify(token, SECRET_KEY) as { email: string };
    const email = decoded.email;

    const existingUser = await pool.query(
      `
       SELECT * FROM users
       WHERE email = $1
      `,
      [email],
    );

    let dbUser;

    if (existingUser.rows.length === 0) {
      const inserted = await pool.query(
        `
         INSERT INTO users (email)
         VALUES ($1)
         RETURNING *
        `,
        [email],
      );

      dbUser = inserted.rows[0];

      await publisher("wallet_created", {
        asset: "USD",
        userId: dbUser.id,
        balance: 5000,
        lockedbalance: 0,
      });
    } else {
      dbUser = existingUser.rows[0];
    }
    const apiToken = jwt.sign({ userId: dbUser.id }, SECRET_KEY, {
      expiresIn: "1h",
    });

    return res.json({
      success: true,
      token: apiToken,
    });
  } catch (err) {
    return res.status(400).json({
      error: "Invalid or expired token",
    });
  }
});

app.get("/balance", async (req, res) => {
  const userId = Number(req.query.id);

  if (!Number.isFinite(userId)) {
    return res.status(400).json({ error: "invalid user id" });
  }

  try {
    const response = await fetch(`${PERSISTENCE_SERVICE_URL}/snapshot/wallets`);
    const wallets = await response.json();

    res.json({
      success: true,
      wallets: wallets[userId] ?? {},
    });
  } catch {
    res.status(500).json({ error: "wallet snapshot failed" });
  }
});

app.post("/deposit", async (req, res) => {
  const { userId, amount, asset = "USD" } = req.body;

  if (!userId || amount == null || amount <= 0 || typeof asset !== "string") {
    return res.status(400).json({ error: "invalid input" });
  }
  await publisher("wallet_deposit", {
    userId,
    asset,
    amount,
  });
  res.json({ sucesss: true });
});

app.post("/withdraw", async (req, res) => {
  const { userId, amount } = req.body;
  if (!userId || amount == null || amount <= 0) {
    return res.status(400).json({ error: "invalid input" });
  }

  await publisher("wallet_withdraw", {
    userId,
    amount,
  });
  res.json({ sucess: true });
});

initAuthDb()
  .then(() => {
    app.listen(4001, () => {
      console.log("Auth service running on 4001");
    });
  })
  .catch(console.error);
