# Built from the services/ folder, so the shared code is included.
# Node 26 runs .ts files directly (it strips the types), so there is no build step.
FROM node:26-slim
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --omit=dev
COPY shared ./shared
COPY inventory ./inventory
USER node
CMD ["node", "inventory/src/server.ts"]
