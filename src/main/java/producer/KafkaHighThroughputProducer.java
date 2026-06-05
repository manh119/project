package producer;

import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

/**
 * High-Throughput Kafka Producer - Java version of Python script.
 * Target: 200,000 records/second.
 *
 * Optimizations applied:
 * 1. Multi-threading: N threads = N CPU cores, mỗi thread có Producer riêng
 * 2. Pre-generated static pool (STATIC_USERNAMES, PRODUCTS,...) giống Python
 * 3. StringBuilder thay vì String.format() để build JSON nhanh hơn
 * 4. ThreadLocalRandom thay vì Random để tránh lock contention giữa threads
 * 5. Tuned Producer config: batch.size, linger.ms, compression, buffer.memory
 * 6. Tắt hoàn toàn acks=1, tắt idempotence để tối đa throughput
 */
public class KafkaHighThroughputProducer {

    // ==================== STATIC POOLS (pre-generated, giống Python) ====================
    private static final int USERNAME_POOL_SIZE = 1000;
    private static final String[] STATIC_USERNAMES = new String[USERNAME_POOL_SIZE];
    private static final String[] PRODUCTS   = {"product1","product2","product3","product4","product5","product6"};
    private static final String[] NAMES      = {"laptop","mobile","tablet","watch","headphone","speaker"};
    private static final String[] CATEGORIES = {"electronic","fashion","grocery","home","beauty","sports"};
    private static final String[] BRANDS     = {"apple","samsung","oneplus","mi","boat","sony"};
    private static final String[] CURRENCIES = {"USD","GBP"};
    private static final String[] PAYMENTS   = {"credit_card","debit_card","online_transfer"};

    private static final DateTimeFormatter ISO_FMT =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS")
                    .withZone(ZoneOffset.UTC);

    static {
        // Pre-generate username pool (tránh gọi faker mỗi record)
        String chars = "abcdefghijklmnopqrstuvwxyz0123456789";
        Random rng = new Random(42);
        for (int i = 0; i < USERNAME_POOL_SIZE; i++) {
            int len = 6 + rng.nextInt(6);
            StringBuilder sb = new StringBuilder(len);
            for (int j = 0; j < len; j++) sb.append(chars.charAt(rng.nextInt(chars.length())));
            STATIC_USERNAMES[i] = sb.toString();
        }
    }

    // ==================== CONFIG ====================
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String TOPIC             = "financial_transactions";
    private static final long   TOTAL_RECORDS     = 20_000_000L;
    private static final int    NUM_THREADS       = Runtime.getRuntime().availableProcessors();

    // ==================== SHARED COUNTER ====================
    private static final AtomicLong sentCount   = new AtomicLong(0);
    private static final AtomicLong failedCount = new AtomicLong(0);

    // ==================== MAIN ====================
    public static void main(String[] args) throws InterruptedException {
        System.out.printf("CPU cores: %d  →  Khởi động %d producer threads%n", NUM_THREADS, NUM_THREADS);
        System.out.printf("Bắt đầu sinh và gửi %,d bản ghi...%n", TOTAL_RECORDS);

        long startTime = System.currentTimeMillis();

        // Chia đều số records cho mỗi thread
        long recordsPerThread = TOTAL_RECORDS / NUM_THREADS;
        long remainder        = TOTAL_RECORDS % NUM_THREADS;

        ExecutorService executor = Executors.newFixedThreadPool(NUM_THREADS);
        List<Future<?>> futures  = new ArrayList<>();

        for (int t = 0; t < NUM_THREADS; t++) {
            long count = recordsPerThread + (t == 0 ? remainder : 0);
            futures.add(executor.submit(new ProducerTask(count)));
        }

        // Chờ tất cả threads xong
        for (Future<?> f : futures) {
            try { f.get(); }
            catch (ExecutionException e) { System.err.println("Thread lỗi: " + e.getCause()); }
        }

        executor.shutdown();

        long elapsed = System.currentTimeMillis() - startTime;
        double seconds = elapsed / 1000.0;
        long sent = sentCount.get();

        System.out.println("─".repeat(55));
        System.out.printf("✅  Hoàn thành!%n");
        System.out.printf("    Tổng bản ghi gửi : %,d%n",  sent);
        System.out.printf("    Lỗi              : %,d%n",  failedCount.get());
        System.out.printf("    Thời gian chạy   : %.2f giây%n", seconds);
        System.out.printf("    Throughput        : %,.0f records/s%n", sent / seconds);
        System.out.println("─".repeat(55));
    }

    // ==================== PRODUCER TASK (mỗi thread một KafkaProducer) ====================
    static class ProducerTask implements Runnable {

        private final long recordCount;

        ProducerTask(long recordCount) {
            this.recordCount = recordCount;
        }

        @Override
        public void run() {
            Properties props = buildProducerConfig();
            try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {

                ThreadLocalRandom rng = ThreadLocalRandom.current();

                // Reusable buffer – tránh tạo StringBuilder mới mỗi record
                StringBuilder sb = new StringBuilder(400);

                for (long i = 0; i < recordCount; i++) {
                    String txId = fastUUID(rng);
                    String json = buildJson(sb, rng, txId);

                    producer.send(
                            new ProducerRecord<>(TOPIC, txId, json),
                            (metadata, exception) -> {
                                if (exception != null) {
                                    failedCount.incrementAndGet();
                                    // Uncomment to debug:
                                    // System.err.println("Delivery failed: " + exception.getMessage());
                                } else {
                                    sentCount.incrementAndGet();
                                }
                            }
                    );

                    // Poll tương đương Python: cứ 2000 records poll một lần
                    // Với Java KafkaProducer, callback được xử lý trong I/O thread nên
                    // không cần poll() thủ công – nhưng ta yield() nhẹ mỗi 5000 để tránh
                    // GC pressure khi queue quá lớn.
                    if ((i & 0x1FFF) == 0) {  // i % 8192 == 0, dùng bitmask nhanh hơn
                        Thread.yield();
                    }
                }

                // QUAN TRỌNG: flush toàn bộ buffer trước khi đóng
                producer.flush();

            } catch (Exception e) {
                System.err.println("ProducerTask error: " + e.getMessage());
            }
        }

        // ==================== KAFKA PRODUCER CONFIG ====================
        private Properties buildProducerConfig() {
            Properties p = new Properties();
            p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,       BOOTSTRAP_SERVERS);
            p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,    StringSerializer.class.getName());
            p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,  StringSerializer.class.getName());

            // --- Throughput tuning ---
            // batch.size: 256KB (Python dùng batch.num.messages=5000 ≈ ~200-300KB)
            p.put(ProducerConfig.BATCH_SIZE_CONFIG,              256 * 1024);

            // linger.ms: chờ 20ms để gom lô (giống Python linger.ms=20)
            p.put(ProducerConfig.LINGER_MS_CONFIG,               20);

            // buffer.memory: tổng RAM cho producer buffer – 256MB/thread
            p.put(ProducerConfig.BUFFER_MEMORY_CONFIG,           256L * 1024 * 1024);

            // compression: lz4 (giống Python)
            p.put(ProducerConfig.COMPRESSION_TYPE_CONFIG,        "lz4");

            // acks=1: chỉ cần Leader xác nhận (giống Python acks=1)
            p.put(ProducerConfig.ACKS_CONFIG,                    "1");

            // max.in.flight: 5 (giống Python max.in.flight.requests.per.connection=5)
            p.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);

            // Tắt idempotence để không bị giới hạn max.in.flight=1
            p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG,      false);

            // Tăng request.timeout để tránh timeout khi broker bận
            p.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG,      30_000);

            // max.block.ms: thay vì crash khi buffer đầy, block tối đa 5s rồi throw
            p.put(ProducerConfig.MAX_BLOCK_MS_CONFIG,            5_000);

            return p;
        }

        // ==================== FAST UUID (không dùng UUID.randomUUID() chậm) ====================
        private static final char[] HEX = "0123456789abcdef".toCharArray();

        private String fastUUID(ThreadLocalRandom rng) {
            long hi = rng.nextLong();
            long lo = rng.nextLong();
            char[] buf = new char[36];
            // format: xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
            int[] pos = {0,8,9,13,14,18,19,23,24};
            long[] parts = {hi >>> 32, (hi >>> 16) & 0xFFFFL, (hi) & 0xFFFFL,
                    (lo >>> 48) & 0xFFFFL, lo & 0xFFFFFFFFFFFFL};
            int[] lens = {8,4,4,4,12};
            int idx = 0;
            for (int p = 0; p < 5; p++) {
                if (p > 0) buf[idx++] = '-';
                long val = parts[p];
                for (int b = lens[p] - 1; b >= 0; b--) {
                    buf[idx + b] = HEX[(int)(val & 0xF)];
                    val >>= 4;
                }
                idx += lens[p];
            }
            return new String(buf);
        }

        // ==================== JSON BUILDER (StringBuilder, không dùng ObjectMapper) ====================
        private String buildJson(StringBuilder sb, ThreadLocalRandom rng, String txId) {
            sb.setLength(0);

            double price    = Math.round(rng.nextDouble(10, 1000) * 100.0) / 100.0;
            int    quantity = rng.nextInt(1, 11);
            double total    = Math.round(price * quantity * 100.0) / 100.0;

            String customerId = STATIC_USERNAMES[rng.nextInt(USERNAME_POOL_SIZE)];
            String productId  = PRODUCTS  [rng.nextInt(PRODUCTS.length)];
            String name       = NAMES     [rng.nextInt(NAMES.length)];
            String category   = CATEGORIES[rng.nextInt(CATEGORIES.length)];
            String brand      = BRANDS    [rng.nextInt(BRANDS.length)];
            String currency   = CURRENCIES[rng.nextInt(CURRENCIES.length)];
            String payment    = PAYMENTS  [rng.nextInt(PAYMENTS.length)];
            String ts         = ISO_FMT.format(Instant.now());

            sb.append("{\"transactionId\":\"").append(txId)
                    .append("\",\"productId\":\"").append(productId)
                    .append("\",\"productName\":\"").append(name)
                    .append("\",\"productCategory\":\"").append(category)
                    .append("\",\"productPrice\":").append(price)
                    .append(",\"productQuantity\":").append(quantity)
                    .append(",\"productBrand\":\"").append(brand)
                    .append("\",\"currency\":\"").append(currency)
                    .append("\",\"customerId\":\"").append(customerId)
                    .append("\",\"transactionDate\":\"").append(ts)
                    .append("\",\"paymentMethod\":\"").append(payment)
                    .append("\",\"totalAmount\":").append(total)
                    .append('}');

            return sb.toString();
        }
    }
}