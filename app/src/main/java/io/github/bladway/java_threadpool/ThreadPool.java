package io.github.bladway.java_threadpool;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

class ThreadPool {
    private static final long KEEP_ALIVE_MILLIS = 300;

    private static final PoolTask STOP = new PoolTask(null, false);
    // Создание ограниченной очереди на блокировке
    private final BlockingQueue<PoolTask> tasks = new LinkedBlockingQueue<>(42000);

    private final int coreThreadCount;
    private final int maxThreadCount;

    private int queuedIoTaskCount;

    private final Object lifecycleLock = new Object();
    private final Object workersLock = new Object();

    private final List<Thread> workers = new ArrayList<>();

    private int activeWorkerCount;
    private boolean shutdown;

    public ThreadPool(int coreThreadCount, int maxThreadCount) {
        this.coreThreadCount = coreThreadCount;
        this.maxThreadCount = maxThreadCount;

        synchronized (workersLock) {
            for (int i = 0; i < coreThreadCount; i++) {
                startWorker(false);
            }
        }
    }

    private static class PoolTask {

        private final Runnable action;

        private final boolean ioBound;

        private PoolTask(Runnable action, boolean ioBound) {
            this.action = action;
            this.ioBound = ioBound;
        }
    }

    private void workerLoop(boolean extra) {
        try {
            while (true) {
                PoolTask task;
                if (extra) {
                    task = tasks.poll(KEEP_ALIVE_MILLIS, TimeUnit.MILLISECONDS);

                    if (task == null) {
                        synchronized (workersLock) {
                            if (queuedIoTaskCount == 0) {
                                break;
                            }
                        }

                        continue;
                    }
                } else {
                    task = tasks.take();
                }

                if (task == STOP) break;

                if (task.ioBound) {
                    synchronized (workersLock) {
                        queuedIoTaskCount--;
                    }
                }

                try {
                    task.action.run();
                } catch (RuntimeException e) {
                    e.printStackTrace();
                }
                // Дополнительный поток завершает работу,
                if (extra) {
                    synchronized (workersLock) {
                        if (queuedIoTaskCount == 0) {
                            break;
                        }
                    }
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            synchronized (workersLock) {
                activeWorkerCount--;
                workers.remove(Thread.currentThread());
                workersLock.notifyAll();
            }
        }
    }

    private int nextWorkerId = 1;
    private void startWorker(boolean extra) {
        Thread worker = new Thread(
                () -> workerLoop(extra),
                "worker-" + nextWorkerId++
        );
        workers.add(worker);
        activeWorkerCount++;
        worker.start();
    }

    private void ensureWorkers() {
        synchronized (workersLock) {
            int target = Math.min(
                    maxThreadCount,
                    coreThreadCount + queuedIoTaskCount / 100
            );

            while (activeWorkerCount < target) {
                startWorker(true);
            }
        }
    }

    private void putTask(Runnable task, boolean ioBound) throws InterruptedException {
        synchronized (lifecycleLock) {
            if (shutdown) {
                throw new IllegalStateException("ThreadPool is shutdown");
            }
            if (ioBound) {
                synchronized (workersLock) {
                    queuedIoTaskCount++;
                }

                ensureWorkers();
            }

            try {
                tasks.put(new PoolTask(task, ioBound));
            } catch (InterruptedException e) {
                if (ioBound) {
                    synchronized (workersLock) {
                        queuedIoTaskCount--;
                    }
                }

                throw e;
            }
        }
    }

    public void executeCpu(Runnable task) throws InterruptedException {
        putTask(task, false);
    }

    public void executeIo(Runnable task) throws InterruptedException {
        putTask(task, true);
    }

    public void shutdown() throws InterruptedException {
        synchronized (lifecycleLock) {
            if (shutdown) {
                return;
            }
            shutdown = true;
            int count;
            synchronized (workersLock) {
                count = activeWorkerCount;
            }
            for (int i = 0; i < count; i++) {
                tasks.put(STOP);
            }
        }
    }

    // Ожидание полного завершения всех рабочих потоков
    public void awaitTermination() throws InterruptedException {
        synchronized (workersLock) {
            while (activeWorkerCount > 0) {
                workersLock.wait();
            }
        }
    }

    public int getWorkerCount() {
        synchronized (workersLock) {
            return activeWorkerCount;
        }
    }

    public int getQueuedIoTaskCount() {
        synchronized (workersLock) {
            return queuedIoTaskCount;
        }
    }

    public int getQueueSize() {
        return tasks.size();
    }

}
