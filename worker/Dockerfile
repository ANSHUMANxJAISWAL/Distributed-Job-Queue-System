# FILE: worker/Dockerfile
FROM node:22-alpine

WORKDIR /app

# Copy dependency manifest
COPY package.json package-lock.json ./

# Install production dependencies only
RUN npm ci --omit=dev && npm cache clean --force

# Copy source code files
COPY --chown=node:node src/ src/

# Run entry point
USER node
CMD ["node", "src/index.js"]
