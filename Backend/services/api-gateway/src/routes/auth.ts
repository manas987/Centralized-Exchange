import { Router } from "express";

const authRouter = Router();

authRouter.post("/magic-link", async (req, res) => {
  try {
    const response = await fetch("http://localhost:4001/magic-link", {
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
    const url = "http://localhost:4001/verify?token=" + token;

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
