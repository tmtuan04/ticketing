import { jest } from '@jest/globals';
import { Logger } from '@nestjs/common';
import type { Redis } from 'ioredis';
import { RedisThrottlerStorage } from './redis-throttler.storage';

function fakeRedis(evalImpl: () => Promise<unknown>) {
  return { eval: jest.fn(evalImpl), disconnect: jest.fn() };
}

describe('RedisThrottlerStorage', () => {
  beforeAll(() => {
    jest.spyOn(Logger.prototype, 'warn').mockImplementation(() => undefined);
  });

  it('maps the Lua result', async () => {
    const redis = fakeRedis(async () => [3, 4500, 0, 0]);
    const storage = new RedisThrottlerStorage(redis as unknown as Redis);
    await expect(storage.increment('ip', 60_000, 10, 60_000, 'default')).resolves.toEqual({
      totalHits: 3,
      timeToExpire: 5,
      isBlocked: false,
      timeToBlockExpire: 0,
    });
  });

  it('fails open on redis errors without reconnecting', async () => {
    const redis = fakeRedis(async () => {
      throw new Error("Stream isn't writeable and enableOfflineQueue options is false");
    });
    const storage = new RedisThrottlerStorage(redis as unknown as Redis);
    const rec = await storage.increment('ip', 60_000, 10, 60_000, 'default');
    expect(rec.isBlocked).toBe(false);
    expect(rec.totalHits).toBe(0);
    expect(redis.disconnect).not.toHaveBeenCalled();
  });

  it('reconnects after a command timeout, at most once per 5s', async () => {
    const redis = fakeRedis(async () => {
      throw new Error('Command timed out');
    });
    const storage = new RedisThrottlerStorage(redis as unknown as Redis);
    const now = jest.spyOn(Date, 'now').mockReturnValue(100_000);
    await storage.increment('ip', 60_000, 10, 60_000, 'default');
    await storage.increment('ip', 60_000, 10, 60_000, 'default');
    expect(redis.disconnect).toHaveBeenCalledTimes(1);
    expect(redis.disconnect).toHaveBeenCalledWith(true);
    now.mockReturnValue(105_001);
    await storage.increment('ip', 60_000, 10, 60_000, 'default');
    expect(redis.disconnect).toHaveBeenCalledTimes(2);
    now.mockRestore();
  });
});
