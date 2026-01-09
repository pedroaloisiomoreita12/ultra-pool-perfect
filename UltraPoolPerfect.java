import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.concurrent.locks.*;

public final class UltraPoolPerfect {

  // ========================= Future =========================
  public static final class MyFuture<T> implements Future<T> {
    private static final int NEW = 0, RUNNING = 1, DONE = 2, FAIL = 3, CANCEL = 4;

    private final Callable<T> task;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition doneCond = lock.newCondition();

    private int state = NEW;
    private T result;
    private Throwable error;
    private Thread runner;

    public MyFuture(Callable<T> task) {
      this.task = Objects.requireNonNull(task);
    }

    void runTask() {
      lock.lock();
      try {
        if (state != NEW) return;
        state = RUNNING;
        runner = Thread.currentThread();
      } finally {
        lock.unlock();
      }

      T v = null;
      Throwable x = null;
      try {
        v = task.call();
      } catch (Throwable t) {
        x = t;
      }

      lock.lock();
      try {
        if (state == RUNNING) {
          if (x == null) { result = v; state = DONE; }
          else { error = x; state = FAIL; }
        }
        runner = null;
        doneCond.signalAll();
      } finally {
        lock.unlock();
      }
    }

    @Override
    public boolean cancel(boolean mayInterruptIfRunning) {
      Thread r = null;
      lock.lock();
      try {
        if (state == DONE || state == FAIL || state == CANCEL) return false;
        if (state == NEW) {
          state = CANCEL;
          doneCond.signalAll();
          return true;
        }
        if (state == RUNNING) {
          state = CANCEL;
          r = runner;
        }
      } finally {
        lock.unlock();
      }
      if (mayInterruptIfRunning && r != null) r.interrupt();
      return true;
    }

    @Override
    public boolean isCancelled() {
      lock.lock();
      try { return state == CANCEL; }
      finally { lock.unlock(); }
    }

    @Override
    public boolean isDone() {
      lock.lock();
      try { return state == DONE || state == FAIL || state == CANCEL; }
      finally { lock.unlock(); }
    }

    @Override
    public T get() throws InterruptedException, ExecutionException {
      lock.lock();
      try {
        while (state == NEW || state == RUNNING) doneCond.await();
        return unwrap();
      } finally {
        lock.unlock();
      }
    }

    @Override
    public T get(long timeout, TimeUnit unit)
        throws InterruptedException, ExecutionException, TimeoutException {
      long nanos = unit.toNanos(timeout);
      lock.lock();
      try {
        while ((state == NEW || state == RUNNING) && nanos > 0)
          nanos = doneCond.awaitNanos(nanos);
        if (state == NEW || state == RUNNING)
          throw new TimeoutException();
        return unwrap();
      } finally {
        lock.unlock();
      }
    }

    private T unwrap() throws ExecutionException {
      try {
        if (state == CANCEL) throw new CancellationException();
        if (state == FAIL) throw new ExecutionException(error);
        return result;
      } finally {
        // Libera referências
        error = null;
        runner = null;
      }
    }
  }

  // ========================= Pool =========================
  public static final class Pool implements AutoCloseable {
    private static final Runnable POISON = () -> {};
    private static final AtomicInteger POOL_SEQ = new AtomicInteger();

    private final BlockingQueue<Runnable> queue = new LinkedBlockingQueue<>();
    private final Thread[] workers;
    private final CountDownLatch termination;
    private final AtomicBoolean shuttingDown = new AtomicBoolean(false);
    private final AtomicBoolean forceShutdown = new AtomicBoolean(false);

    public Pool(int nThreads) {
      if (nThreads <= 0) throw new IllegalArgumentException("threads <= 0");
      workers = new Thread[nThreads];
      termination = new CountDownLatch(nThreads);

      int poolId = POOL_SEQ.incrementAndGet();
      for (int i = 0; i < nThreads; i++) {
        Thread t = new Thread(workerLoop(), "UltraPool-" + poolId + "-" + i);
        t.setDaemon(true);
        workers[i] = t;
        t.start();
      }
    }

    private Runnable workerLoop() {
      return () -> {
        boolean preserveInterrupt = false;
        try {
          for (;;) {
            Runnable r;
            try {
              r = queue.take();
            } catch (InterruptedException ie) {
              if (forceShutdown.get()) break;
              preserveInterrupt = true;
              continue;
            }
            if (r == POISON) break;
            try {
              r.run();
            } catch (Throwable ignored) {}
          }
        } finally {
          if (preserveInterrupt) Thread.currentThread().interrupt();
          termination.countDown();
        }
      };
    }

    public boolean isShutdown() { return shuttingDown.get(); }
    public boolean isTerminated() { return termination.getCount() == 0; }

    public <T> MyFuture<T> submit(Callable<T> c) {
      Objects.requireNonNull(c);
      if (shuttingDown.get()) throw new RejectedExecutionException();

      MyFuture<T> f = new MyFuture<>(c);
      Runnable task = f::runTask;
      queue.offer(task);

      if (shuttingDown.get() && queue.remove(task))
        throw new RejectedExecutionException();
      return f;
    }

    public MyFuture<?> submit(Runnable r) {
      return submit(Executors.callable(r, null));
    }

    public void execute(Runnable r) {
      submit(Executors.callable(r, null));
    }

    public void shutdown() {
      if (!shuttingDown.compareAndSet(false, true)) return;
      for (int i = 0; i < workers.length; i++) queue.offer(POISON);
    }

    public List<Runnable> shutdownNow() {
      shuttingDown.set(true);
      forceShutdown.set(true);
      List<Runnable> rest = new ArrayList<>();
      queue.drainTo(rest);
      rest.removeIf(r -> r == POISON);
      for (int i = 0; i < workers.length; i++) queue.offer(POISON);
      for (Thread t : workers) t.interrupt();
      return rest;
    }

    public boolean awaitTermination(long t, TimeUnit u) throws InterruptedException {
      return termination.await(t, u);
    }

    @Override public void close() { shutdown(); }
  }

  // ========================= Teste rápido =========================
  public static void main(String[] args) throws Exception {
    try (Pool pool = new Pool(2)) {
      MyFuture<Integer> f = pool.submit(() -> 21 * 2);
      System.out.println("Result = " + f.get());

      MyFuture<Void> g = pool.submit(() -> { Thread.sleep(1000); return null; });
      Thread.sleep(100);
      g.cancel(true);
      try { g.get(); } catch (CancellationException ok) { System.out.println("Cancel OK"); }

      pool.shutdown();
      pool.awaitTermination(2, TimeUnit.SECONDS);
      System.out.println("Terminated = " + pool.isTerminated());
    }
  }
}
