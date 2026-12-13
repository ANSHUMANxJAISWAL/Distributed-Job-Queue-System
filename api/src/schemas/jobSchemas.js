// FILE: api/src/schemas/jobSchemas.js
import { z } from 'zod';

export const emailSchema = z.object({
  to: z.string().email('Invalid email address'),
  subject: z.string().min(1, 'Subject must not be empty'),
  templateId: z.string().min(1, 'Template ID must not be empty'),
});

const isoDateSchema = z.string()
  .regex(/^\d{4}-\d{2}-\d{2}$/, 'Date must use YYYY-MM-DD format')
  .refine((value) => {
    const parsed = new Date(`${value}T00:00:00.000Z`);
    return !Number.isNaN(parsed.valueOf()) && parsed.toISOString().slice(0, 10) === value;
  }, 'Invalid calendar date');

export const reportSchema = z.object({
  reportType: z.enum(['SUMMARY', 'DETAILED', 'AUDIT']),
  userId: z.string().min(1, 'User ID must not be empty'),
  dateRange: z.object({
    from: isoDateSchema,
    to: isoDateSchema,
  }).refine(({ from, to }) => from <= to, { message: 'Start date must not be after end date', path: ['to'] }),
});

export const dataExportSchema = z.object({
  format: z.enum(['csv', 'json', 'parquet']),
  filters: z.record(z.any()).default({}),
});

export const jobTypes = ['email', 'report', 'dataExport'];

/**
 * Validates a job payload based on its type.
 *
 * @param {string} type - The type of job (e.g. 'email', 'report', 'dataExport').
 * @param {object} payload - The job payload to validate.
 * @returns {object} The validated payload parsed by Zod.
 * @throws {Error} Error if type is unknown or validation fails.
 */
export function validateJobPayload(type, payload) {
  if (!jobTypes.includes(type)) {
    const error = new Error(`Unknown job type: ${type}`);
    error.status = 400;
    throw error;
  }

  if (!payload || typeof payload !== 'object') {
    const error = new Error('Payload must be a valid object');
    error.status = 422;
    throw error;
  }

  switch (type) {
    case 'email':
      return emailSchema.parse(payload);
    case 'report':
      return reportSchema.parse(payload);
    case 'dataExport':
      return dataExportSchema.parse(payload);
    default:
      const error = new Error(`Unknown job type: ${type}`);
      error.status = 400;
      throw error;
  }
}
