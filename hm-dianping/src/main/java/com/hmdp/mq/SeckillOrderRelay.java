package com.hmdp.mq;

import com.hmdp.config.RabbitMQConfig;
import com.hmdp.dto.SeckillOrderMessage;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.connection.stream.Consumer;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.connection.stream.RecordId;
import org.springframework.data.redis.connection.stream.StreamOffset;
import org.springframework.data.redis.connection.stream.StreamReadOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import javax.annotation.PostConstruct;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

@Component
@Slf4j
public class SeckillOrderRelay {
    private static final String STREAM_KEY = "stream.orders";
    private static final String GROUP_NAME = "seckill.order.group";
    private static final String CONSUMER_NAME = "seckill-order-relay";
    private static final Duration BLOCK_TIMEOUT = Duration.ofSeconds(2);
    private static final long CONFIRM_TIMEOUT_SECONDS = 5L;

    private final ExecutorService relayExecutor = Executors.newSingleThreadExecutor();

    @Autowired
    private StringRedisTemplate stringRedisTemplate;
    @Autowired
    private RabbitTemplate rabbitTemplate;

    @PostConstruct
    public void init() {
        // 1. 确保 Consumer Group 存在
        createGroupIfNecessary();

        // 2. 启动后台中继线程
        relayExecutor.submit(() -> {
            while (true) {  // 永不停止的中继循环
                try {
                    // 3. 优先处理崩溃恢复的遗留消息
                    handlePendingList();

                    // 4. 阻塞读取新消息（最多等 2 秒）
                    List<MapRecord<String, Object, Object>> records = stringRedisTemplate.opsForStream().read(
                            Consumer.from(GROUP_NAME, CONSUMER_NAME),
                            StreamReadOptions.empty().count(1).block(BLOCK_TIMEOUT),
                            StreamOffset.create(STREAM_KEY, ReadOffset.lastConsumed())  // 从最后消费位置继续
                    );

                    // 5. 处理单条消息
                    if (records == null || records.isEmpty()) {
                        continue;  // 超时未读到消息，继续下一轮
                    }
                    handleRecord(records.get(0));

                } catch (Exception e) {
                    log.error("Redis Stream relay 处理失败", e);
                    // 6. 异常后短暂休眠，避免疯狂重试耗尽资源
                    try {
                        TimeUnit.SECONDS.sleep(1);
                    } catch (InterruptedException ex) {
                        Thread.currentThread().interrupt();
                        return;  // 线程被中断，优雅退出
                    }
                }
            }
        });
    }

    private void createGroupIfNecessary() {
        // 1. 如果 Stream 不存在，先写入一条初始化消息（Stream 必须至少有一条消息才能创建 Group）
        Boolean exists = stringRedisTemplate.hasKey(STREAM_KEY);
        if (Boolean.FALSE.equals(exists)) {
            Map<String, String> initMessage = new HashMap<>();
            initMessage.put("init", "0");
            stringRedisTemplate.opsForStream().add(STREAM_KEY, initMessage);
        }

        // 2. 尝试创建 Consumer Group
        try {
            // ReadOffset.latest() 表示从创建时刻之后的新消息开始消费，不消费历史消息
            stringRedisTemplate.opsForStream().createGroup(STREAM_KEY, ReadOffset.latest(), GROUP_NAME);
        } catch (Exception e) {
            // 3. 忽略"组已存在"的错误 (BUSYGROUP)
            String message = e.getMessage();
            if (message == null || !message.contains("BUSYGROUP")) {
                throw e;  // 其他异常向上抛出
            }
        }
    }

    private void handlePendingList() {
        while (true) {
            // 1. 从 PENDING 列表读取未确认的消息（从开头 "0" 开始）
            List<MapRecord<String, Object, Object>> pendingRecords = stringRedisTemplate.opsForStream().read(
                    Consumer.from(GROUP_NAME, CONSUMER_NAME),
                    StreamReadOptions.empty().count(1),  // 每次只处理 1 条，避免批量失败
                    StreamOffset.create(STREAM_KEY, ReadOffset.from("0"))  // 从流开头扫描 PENDING
            );

            // 2. 没有待处理消息则返回
            if (pendingRecords == null || pendingRecords.isEmpty()) {
                return;
            }

            // 3. 处理单条消息（复用 handleRecord 逻辑）
            handleRecord(pendingRecords.get(0));
        }
    }

    private void handleRecord(MapRecord<String, Object, Object> record) {
        // 1. 解析 Stream 中的字段
        Map<Object, Object> value = record.getValue();
        Long orderId = Long.valueOf(value.get("orderId").toString());
        Long userId = Long.valueOf(value.get("userId").toString());
        Long voucherId = Long.valueOf(value.get("voucherId").toString());

        // 2. 构建业务消息对象
        SeckillOrderMessage message = new SeckillOrderMessage(orderId, userId, voucherId);

        // 3. 发布到 RabbitMQ（含 Confirm 和 XACK 逻辑）
        publishToRabbit(message, record.getId());
    }

    private void publishToRabbit(SeckillOrderMessage message, RecordId recordId) {
        // 1. 关联数据：用 orderId 作为 CorrelationData ID，方便追踪
        CorrelationData correlationData = new CorrelationData(message.getOrderId().toString());

        try {
            // 2. 发送消息到 RabbitMQ
            rabbitTemplate.convertAndSend(
                    RabbitMQConfig.SECKILL_EXCHANGE,
                    RabbitMQConfig.SECKILL_ROUTING_KEY,
                    message,
                    correlationData  // 绑定确认回调
            );

            // 3. 同步等待 Broker 的 Confirm 确认（最多等 5 秒）
            CorrelationData.Confirm confirm = correlationData.getFuture()
                    .get(CONFIRM_TIMEOUT_SECONDS, TimeUnit.SECONDS);

            // 4. 检查 Confirm 结果
            if (!confirm.isAck()) {
                throw new IllegalStateException("RabbitMQ confirm nack: " + confirm.getReason());
            }

            // 5. 检查是否有 Return 回调（路由失败）
            Message returnedMessage = correlationData.getReturnedMessage();
            if (returnedMessage != null) {
                throw new IllegalStateException("RabbitMQ returned message for orderId=" + message.getOrderId());
            }

            // 6. ✅ 全部成功：执行 XACK 确认，消息从 PENDING 列表中移除
            stringRedisTemplate.opsForStream().acknowledge(STREAM_KEY, GROUP_NAME, recordId);
            log.info("Redis Stream relay 投递成功：orderId={}, recordId={}", message.getOrderId(), recordId.getValue());

        } catch (AmqpException e) {
            // 7. AMQP 协议异常（如连接断开）：直接抛出，不 XACK
            throw e;
        } catch (Exception e) {
            // 8. 其他异常（超时、序列化失败等）：包装后抛出，不 XACK
            throw new RuntimeException("Redis Stream relay 投递 RabbitMQ 失败，orderId=" + message.getOrderId(), e);
        }
    }
}
