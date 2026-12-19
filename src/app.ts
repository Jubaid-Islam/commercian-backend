import cors from 'cors';
import express from 'express';
import { createServer } from 'node:http';

const app = express();
app.use(cors({ origin: process.env.CLIENT_URL || 'http://localhost:3000' }));
app.use(express.json());

app.get('/api/health', (_req, res) => {
  res.json({ ok: true });
});

export const httpServer = createServer(app);
export default app;
