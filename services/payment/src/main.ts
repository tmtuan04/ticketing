import { ConsoleLogger } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import type { NestExpressApplication } from '@nestjs/platform-express';
import { AppModule } from './app.module';
import { configureApp } from './common/http';
import { loadConfig } from './config';

async function bootstrap() {
  // .env chỉ dùng khi chạy local; biến môi trường có sẵn được ưu tiên
  try {
    process.loadEnvFile();
  } catch {
    // không có .env
  }
  const config = loadConfig();
  const app = await NestFactory.create<NestExpressApplication>(AppModule.forRoot(config), {
    // giữ body thô cho việc xác minh chữ ký webhook
    rawBody: true,
    logger: new ConsoleLogger({ json: true, logLevels: config.logLevels }),
  });
  configureApp(app);
  // Đứng sau ingress (Traefik trên K8s) giữ kết nối keep-alive: Node mặc định đóng socket rảnh sau
  // 5s, ngắn hơn thời gian giữ kết nối rảnh của ingress (30s), nên ingress có thể gửi request lên
  // socket vừa bị đóng => 502. Giống gateway/src/main.ts: backend phải giữ lâu hơn ingress.
  const server = app.getHttpServer();
  server.keepAliveTimeout = 65_000;
  server.headersTimeout = 66_000;
  await app.listen(config.port);
}

void bootstrap();
