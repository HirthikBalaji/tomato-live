import { FastifyError, FastifyInstance, FastifyReply, FastifyRequest } from 'fastify';
import { ZodError } from 'zod';

export class AppError extends Error {
  public readonly statusCode: number;
  public readonly code: string;
  public readonly details: unknown;

  constructor(
    statusCode: number,
    code: string,
    message: string,
    details: unknown = null
  ) {
    super(message);
    this.statusCode = statusCode;
    this.code = code;
    this.details = details;
    this.name = 'AppError';
  }
}

export function formatErrorResponse(
  code: string,
  message: string,
  details: unknown = null
) {
  return {
    error: {
      code,
      message,
      details,
    },
  };
}

export function registerErrorHandlers(app: FastifyInstance) {
  app.setNotFoundHandler((req: FastifyRequest, reply: FastifyReply) => {
    reply
      .status(404)
      .send(
        formatErrorResponse(
          'NOT_FOUND',
          `Route ${req.method} ${req.url} not found`,
          { method: req.method, path: req.url }
        )
      );
  });

  app.setErrorHandler(
    (err: FastifyError | AppError | ZodError | Error, req: FastifyRequest, reply: FastifyReply) => {
      if (err instanceof AppError) {
        return reply
          .status(err.statusCode)
          .send(formatErrorResponse(err.code, err.message, err.details));
      }

      if (err instanceof ZodError) {
        return reply.status(400).send(
          formatErrorResponse('VALIDATION_ERROR', 'Request validation failed', {
            issues: err.issues.map((i) => ({
              path: i.path.join('.'),
              message: i.message,
              code: i.code,
            })),
          })
        );
      }

      const fastifyErr = err as FastifyError;
      if (fastifyErr.validation) {
        return reply.status(400).send(
          formatErrorResponse('VALIDATION_ERROR', fastifyErr.message, {
            validation: fastifyErr.validation,
          })
        );
      }

      if (fastifyErr.statusCode && fastifyErr.statusCode < 500) {
        const code =
          fastifyErr.statusCode === 429
            ? 'RATE_LIMITED'
            : fastifyErr.code || 'BAD_REQUEST';
        return reply
          .status(fastifyErr.statusCode)
          .send(formatErrorResponse(code, fastifyErr.message, null));
      }

      req.log.error({ err }, 'Unhandled internal error');
      return reply
        .status(500)
        .send(
          formatErrorResponse(
            'INTERNAL_ERROR',
            'An unexpected error occurred',
            null
          )
        );
    }
  );
}
