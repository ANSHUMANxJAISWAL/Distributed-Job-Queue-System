import express from 'express';
import 'express-async-errors';
import crypto from 'crypto';
import path from 'path';
import { fileURLToPath } from 'url';
import jobsRouter, { healthHandler, metricsHandler } from './routes/jobs.js';
import { bullBoardRouter } from './bullboard.js';
import { queue, queueEvents, deadLetterQueue } from './queues/jobQueue.js';
import { redisClient } from './redisConfig.js';
import { isApiKeyValid, requireApiKey } from './middleware/apiKeyAuth.js';
import { logger } from './logger.js';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const app = express();
app.set('trust proxy', 1);
const port = process.env.PORT || 3000;

app.use((req, res, next) => {
  res.setHeader('X-Content-Type-Options', 'nosniff');
  res.setHeader('X-Frame-Options', 'DENY');
  res.setHeader('Referrer-Policy', 'strict-origin-when-cross-origin');
  res.setHeader('Permissions-Policy', 'camera=(), microphone=(), geolocation=()');
  if (process.env.NODE_ENV === 'production' && req.secure) {
    res.setHeader('Strict-Transport-Security', 'max-age=31536000; includeSubDomains');
  }
  next();
});

// Serve static frontend dashboard
app.use(express.static(path.join(__dirname, 'public')));

// Middleware for parsing JSON requests
app.use(express.json({ limit: '256kb' }));

// Inject TraceId / Request Correlation ID middleware
app.use((req, res, next) => {
  const suppliedTraceId = req.header('x-trace-id');
  req.traceId = suppliedTraceId && /^[\w.-]{1,128}$/.test(suppliedTraceId)
    ? suppliedTraceId
    : crypto.randomUUID();
  res.setHeader('x-trace-id', req.traceId);
  next();
});

// Request logging middleware
app.use((req, res, next) => {
  const start = Date.now();
  res.on('finish', () => {
    logger.info({
      event: 'http_request',
      traceId: req.traceId,
      method: req.method,
      url: req.originalUrl,
      statusCode: res.statusCode,
      durationMs: Date.now() - start,
    }, `${req.method} ${req.originalUrl} finished with ${res.statusCode}`);
  });
  next();
});

// Mount Bull Board dashboard
app.get('/auth/check', (req, res) => {
  const authRequired = Boolean(process.env.ADMIN_API_KEY) || process.env.NODE_ENV === 'production';
  const authenticated = isApiKeyValid(req);
  res.setHeader('Cache-Control', 'no-store');
  if (authenticated && process.env.ADMIN_API_KEY) {
    res.cookie('nexusqueue_session', process.env.ADMIN_API_KEY, {
      httpOnly: true,
      secure: process.env.NODE_ENV === 'production',
      sameSite: 'strict',
      path: '/',
      maxAge: 12 * 60 * 60 * 1000,
    });
  }
  return res.status(authenticated ? 200 : 401).json({ authenticated, authRequired });
});

app.use('/admin/queues', requireApiKey, bullBoardRouter);

// Global health check endpoint
app.get('/health', healthHandler);

// Global Prometheus metrics endpoint
app.get('/metrics', (req, res, next) => {
  res.setHeader('Cache-Control', 'no-store');
  next();
}, metricsHandler);

// Mount jobs router endpoints
app.use('/jobs', requireApiKey, jobsRouter);

// Global error handler
app.use((err, req, res, next) => {
  logger.error({
    event: 'api_error',
    traceId: req.traceId,
    error: err.message,
    stack: err.stack,
  }, `API Error: ${err.message}`);

  const status = Number.isInteger(err.status) && err.status >= 400 && err.status < 500 ? err.status : 500;
  res.status(status).json({
    error: status === 500 ? 'Internal server error.' : err.message || 'Bad request.',
  });
});

// Start listening for traffic
const server = app.listen(port, () => {
  logger.info({
    event: 'api_started',
    data: { port }
  }, `API Server listening on port ${port}`);
});

/**
 * Handle graceful shutdown of the Express HTTP server and BullMQ Queue.
 *
 * @param {string} signal - The exit signal received.
 */
const gracefulShutdown = async (signal) => {
  logger.info({
    event: 'api_shutdown_start',
    data: { signal }
  }, `Shutdown signal ${signal} received. Closing connections...`);

  // Close HTTP server to stop accepting new requests
  server.close(async () => {
    logger.info({ event: 'http_server_closed' }, 'HTTP server stopped accepting new requests.');

    try {
      // Close the BullMQ queue instance connection
      await Promise.all([queue.close(), queueEvents.close(), deadLetterQueue.close(), redisClient.quit()]);
      logger.info({ event: 'queue_connection_closed' }, 'BullMQ queue connection closed.');
      process.exit(0);
    } catch (err) {
      logger.error({
        event: 'queue_close_failed',
        error: err.message
      }, `Queue close failed: ${err.message}`);
      process.exit(1);
    }
  });

  // Force close after 10 seconds if graceful shutdown takes too long
  setTimeout(() => {
    logger.warn({ event: 'shutdown_timeout_forced' }, 'Shutdown timed out. Forcing termination.');
    process.exit(1);
  }, 10000);
};

// Listen for termination signals
process.on('SIGTERM', () => gracefulShutdown('SIGTERM'));
process.on('SIGINT', () => gracefulShutdown('SIGINT'));
