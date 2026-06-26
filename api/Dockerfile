# FILE: api/Dockerfile
FROM node:20-alpine

# Install curl for docker-compose healthcheck
RUN apk add --no-cache curl

WORKDIR /app

# Copy dependency manifest
COPY package.json ./

# Install production dependencies only
RUN npm install --omit=dev

# Copy source code files
COPY src/ src/

# Expose port
EXPOSE 3000

# Run entry point
CMD ["node", "src/index.js"]
