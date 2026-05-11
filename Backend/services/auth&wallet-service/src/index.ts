import express from "express";
import nodemailer from "nodemailer";
import { createKafka } from "../../../shared/kafka";
import { createProducer } from "../../../shared/kafka/producer";
import jwt from "jsonwebtoken";
import { pool } from "./db";
import { error } from "node:console";

const app = express();
const transporter = nodemailer.createTransport({
  service: "gmail",
  auth: {
    user: "manaskushwaha123@gmail.com",
    pass: "whty ldzu vkhv fhqt",
  },
});
const SECRET_KEY = "NIGGA JI";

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

app.post("/magic-link", async (req, res) => {
  const { email } = req.body;
  if (typeof email !== "string") {
    return res.status(400).json({ error: "Invalid email" });
  }

  const token = jwt.sign({ email }, SECRET_KEY, { expiresIn: "10m" });

  const link = "http://localhost:3000/auth/verify?token=" + token;

  await transporter.sendMail({
    from: "no-reply@test.com",
    to: email,
    subject: "Your magic login link",
    text: `Click here: ${link}`,
  });

  res.json({
    success: true,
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

app.get("/balance", async (req, res) => {});

app.post("/deposit", async (req, res) => {
  const { userId, amount } = req.body;

  if (!userId || amount == null || amount <= 0) {
    return res.status(400).json({ error: "invalid input" });
  }
  await publisher("wallet_deposit", {
    userId,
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

app.listen(4001, () => {
  console.log("Auth service running on 4001");
});
