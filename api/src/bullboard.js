// FILE: api/src/bullboard.js
import { createBullBoard } from '@bull-board/api';
import { BullMQAdapter } from '@bull-board/api/bullMQAdapter';
import { ExpressAdapter } from '@bull-board/express';
import { queue } from './queues/jobQueue.js';

// Setup Express UI adapter for Bull Board
const serverAdapter = new ExpressAdapter();
serverAdapter.setBasePath('/admin/queues');

// Register the job queue in Bull Board
createBullBoard({
  queues: [new BullMQAdapter(queue)],
  serverAdapter,
});

// Export the router to mount on the Express app
export const bullBoardRouter = serverAdapter.getRouter();
