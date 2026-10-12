import express from 'express';
import 'express-async-errors';
import crypto from 'crypto';
import path from 'path';
import { fileURLToPath } from 'url';
import jobsRouter, { healthHandler, metricsHandler } from './routes/jobs.js';
import { bullBoardRouter } from './bullboard.js';
import { queue, queueEvents, deadLetterQueue } from './queues/jobQueue.js';
import { redisClient } from './routes/jobs.js';
import { logger } from './logger.js';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const app = express();
const port = process.env.PORT || 3000;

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
app.use('/admin/queues', bullBoardRouter);

// Global health check endpoint
app.get('/health', healthHandler);

// Global Prometheus metrics endpoint
app.get('/metrics', metricsHandler);

// Mount jobs router endpoints
app.use('/jobs', jobsRouter);

// Global error handler
app.use((err, req, res, next) => {
  logger.error({
    event: 'api_error',
    traceId: req.traceId,
    error: err.message,
    stack: err.stack,
  }, `API Error: ${err.message}`);

  res.status(err.status || 500).json({
    error: err.message || 'Internal Server Error',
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
