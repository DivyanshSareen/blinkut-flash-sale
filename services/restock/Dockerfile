# Built with the services/ folder as context, so the shared code is included.
FROM node:26-slim
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --omit=dev
COPY shared ./shared
COPY restock ./restock
USER node
CMD ["node", "restock/src/restock.ts"]
