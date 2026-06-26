FROM node:20-alpine AS builder
WORKDIR /app

# Install dependencies needed for node-gyp (if any native modules are added later)
RUN apk add --no-cache python3 make g++

COPY package*.json ./
RUN npm ci

COPY . .
RUN npm run build

# Production image
FROM node:20-alpine
WORKDIR /app

COPY package*.json ./
RUN npm ci --omit=dev

COPY --from=builder /app/dist ./dist

# The default command will be overridden in docker-compose.yml for worker/api
CMD ["node", "dist/api/server.js"]
