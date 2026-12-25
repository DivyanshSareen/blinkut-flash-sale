# Built with the services/ folder as context, so the shared code is included.
FROM node:26-slim
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --omit=dev
COPY shared ./shared
COPY checkout ./checkout
USER node
CMD ["node", "checkout/src/server.ts"]
