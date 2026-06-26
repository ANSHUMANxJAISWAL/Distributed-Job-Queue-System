# FILE: worker/Dockerfile
FROM node:20-alpine

WORKDIR /app

# Copy dependency manifest
COPY package.json ./

# Install production dependencies only
RUN npm install --omit=dev

# Copy source code files
COPY src/ src/

# Run entry point
CMD ["node", "src/index.js"]
