# FILE: api/Dockerfile
FROM node:22-alpine

# Install curl for docker-compose healthcheck
RUN apk add --no-cache curl

WORKDIR /app

# Copy dependency manifest
COPY package.json package-lock.json ./

# Install production dependencies only
RUN npm ci --omit=dev && npm cache clean --force

# Copy source code files
COPY --chown=node:node src/ src/

# Expose port
EXPOSE 3000

# Run entry point
USER node
CMD ["node", "src/index.js"]
