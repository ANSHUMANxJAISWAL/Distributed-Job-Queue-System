import express, { Request, Response, NextFunction } from 'express';
import dotenv from 'dotenv';
import { jobQueue, deadLetterQueue } from '../queues/jobQueue';
import { JobPayload } from '../types/job.types';

dotenv.config();

const app = express();
app.use(express.json());

const PORT = parseInt(process.env.PORT ?? '3000', 10);

// ─── Routes ───────────────────────────────────────────────────────────────────

/**
 * GET /health
 * Simple liveness probe.
 */
app.get('/health', (_req: Request, res: Response) => {
  res.json({ status: 'ok' });
});

/**
 * GET /jobs/failed
 * Returns all jobs currently sitting in the deadLetterQueue
 */
app.get('/jobs/failed', async (_req: Request, res: Response, next: NextFunction) => {
  try {
    const failedJobs = await deadLetterQueue.getJobs(['failed', 'waiting']);
    res.json(failedJobs);
  } catch (err) {
    next(err);
  }
});

/**
 * POST /jobs
 * Accepts a JobPayload in the request body, enqueues it, and returns the job ID.
 *
 * Body: { type: string, payload: object, priority?: number }
 * Response: { jobId: string, status: "queued" }
 */
app.post('/jobs', async (req: Request, res: Response, next: NextFunction) => {
  try {
    const body = req.body as Partial<JobPayload>;

    if (!body.type || typeof body.payload !== 'object' || body.payload === null) {
      res.status(400).json({
        error: 'Invalid request body. "type" (string) and "payload" (object) are required.',
      });
      return;
    }

    const jobData: JobPayload = {
      type: body.type,
      payload: body.payload,
      priority: body.priority,
    };

    const job = await jobQueue.add(jobData.type, jobData, {
      priority: jobData.priority,
    });

    console.log(`[API] Job enqueued — id=${job.id}, type=${jobData.type}`);

    res.status(201).json({
      jobId: job.id,
      status: 'queued',
    });
  } catch (err) {
    next(err);
  }
});

/**
 * GET /jobs/:id
 * Returns the current state of a job by its BullMQ job ID.
 *
 * Response: { jobId, name, state, progress, returnValue?, failedReason? }
 */
app.get('/jobs/:id', async (req: Request, res: Response, next: NextFunction) => {
  try {
    const { id } = req.params;
    const job = await jobQueue.getJob(id);

    if (!job) {
      res.status(404).json({ error: `Job with id "${id}" not found.` });
      return;
    }

    const state = await job.getState();

    res.json({
      jobId: job.id,
      name: job.name,
      state,
      progress: job.progress,
      data: job.data,
      ...(job.returnvalue !== undefined && { returnValue: job.returnvalue }),
      ...(job.failedReason && { failedReason: job.failedReason }),
      createdAt: new Date(job.timestamp).toISOString(),
      processedAt: job.processedOn ? new Date(job.processedOn).toISOString() : null,
      finishedAt: job.finishedOn ? new Date(job.finishedOn).toISOString() : null,
    });
  } catch (err) {
    next(err);
  }
});

// ─── Global error handler ─────────────────────────────────────────────────────
app.use((err: Error, _req: Request, res: Response, _next: NextFunction) => {
  console.error('[API] Unhandled error:', err.message);
  res.status(500).json({ error: 'Internal server error', message: err.message });
});

// ─── Start ────────────────────────────────────────────────────────────────────
app.listen(PORT, () => {
  console.log(`[API] Server listening on http://localhost:${PORT}`);
  console.log('[API] Routes: POST /jobs | GET /jobs/:id | GET /health');
});

export default app;
