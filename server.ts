import dotenv from 'dotenv';
import { fileURLToPath } from 'node:url';
import dns from 'node:dns';

dotenv.config({ path: fileURLToPath(new URL('./.env', import.meta.url)) });
dns.setServers(['1.1.1.1', '1.0.0.1']);

const [{ httpServer }, { default: connectDB }, { createSocketServer }] = await Promise.all([
  import('./src/app.js'),
  import('./src/config/db.js'),
  import('./src/socket.js'),
]);

const PORT = Number(process.env.PORT) || 5000;

connectDB()
  .then(() => {
    createSocketServer(httpServer);
    httpServer.once('error', (error: NodeJS.ErrnoException) => {
      if (error.code === 'EADDRINUSE') {
        console.error(`Port ${PORT} is already in use. Stop the existing backend or set PORT to another port.`);
        process.exit(1);
      }
      throw error;
    });
    httpServer.listen(PORT, () => {
      console.log(`Server running on port ${PORT}`);
    });
  })
  .catch((error) => {
    console.error('Failed to start server:', error);
    process.exit(1);
  });


