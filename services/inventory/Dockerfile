# Node 26 runs .ts files directly (it strips the types), so there is no build step.
FROM node:26-slim
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --omit=dev
COPY schema.sql ./
COPY src ./src
USER node
CMD ["node", "src/server.ts"]
