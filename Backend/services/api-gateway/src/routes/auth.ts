import { Router } from "express";

const authRouter = Router();

const AUTH_SERVICE_URL = process.env.AUTH_SERVICE_URL ?? "http://localhost:4001";

authRouter.post("/magic-link", async (req, res) => {
  try {
    const response = await fetch(`${AUTH_SERVICE_URL}/magic-link`, {
      method: "POST",
      headers: { "Content-type": "application/json" },
      body: JSON.stringify(req.body),
    });

    const data = await response.json();

    res.json(data);
  } catch (err) {
    res.status(500).json({ error: "auth service failed ): " });
  }
});

authRouter.get("/verify", async (req, res) => {
  const token = req.query.token;
  try {
    const url = `${AUTH_SERVICE_URL}/verify?token=` + token;

    const response = await fetch(url, {
      method: "GET",
    });

    const data = await response.json();

    res.json(data);
  } catch (err) {
    res.status(500).json({ error: "Auth service failed ): " });
  }
});

export default authRouter;
