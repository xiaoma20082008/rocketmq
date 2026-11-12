package org.apache.rocketmq.store.delay;

import org.apache.rocketmq.common.constant.LoggerName;
import org.apache.rocketmq.common.message.MessageDecoder;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.logging.InternalLogger;
import org.apache.rocketmq.logging.InternalLoggerFactory;
import org.apache.rocketmq.store.AllocateMappedFileService;
import org.apache.rocketmq.store.MappedFile;
import org.apache.rocketmq.store.MappedFileQueue;
import org.apache.rocketmq.store.SelectMappedBufferResult;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.concurrent.ConcurrentHashMap;

import static org.apache.rocketmq.store.delay.DelayService.resolveFolder;

public class DelayLogService {
    private static final InternalLogger log = InternalLoggerFactory.getLogger(LoggerName.STORE_LOGGER_NAME);
    private static final int DELAY_LOG_FILE_SIZE = 50 * 1024 * 1024; // 延时消息 WAL 文件，50MB
    private final String storePath;
    private final AllocateMappedFileService allocateMappedFileService;
    private final ConcurrentHashMap<Long, MappedFileQueue> walFileMap = new ConcurrentHashMap<>();

    public DelayLogService(String logDir, AllocateMappedFileService allocateMappedFileService) throws IOException {
        this.storePath = logDir;
        this.allocateMappedFileService = allocateMappedFileService;
    }

    public long appendMessage(long fileId, byte[] rawBytes) {
        try {
            MappedFileQueue logQueue = getOrCreateLogQueue(fileId);
            MappedFile activeLogFile = logQueue.getLastMappedFile();

            boolean needCreate = activeLogFile == null
                    || activeLogFile.isFull()
                    || activeLogFile.getWrotePosition() + rawBytes.length > DELAY_LOG_FILE_SIZE;

            // fill full
            if (activeLogFile != null && (activeLogFile.getWrotePosition() + rawBytes.length) > DELAY_LOG_FILE_SIZE) {
                activeLogFile.appendMessage(new byte[DELAY_LOG_FILE_SIZE - activeLogFile.getWrotePosition()]);
            }

            if (needCreate) {
                activeLogFile = logQueue.getLastMappedFile(0);
            }

            long delayWalOffset = activeLogFile.getFileFromOffset() + activeLogFile.getWrotePosition();

            if (!activeLogFile.appendMessage(rawBytes)) {
                throw new RuntimeException("appendMessage returned false, WAL space insufficient, fileId=" + fileId
                        + ", bytes=" + rawBytes.length);
            }

            return delayWalOffset;
        } catch (Exception e) {
            log.error("[DelayLog] append log failed", e);
            throw new RuntimeException("Append to delay commitlog failed", e);
        }
    }

    public MessageExt getMessage(long fileId, long offset, int size) {
        MappedFileQueue delayLogQueue = getOrCreateLogQueue(fileId);
        if (delayLogQueue == null) return null;

        MappedFile mappedFile = delayLogQueue.findMappedFileByOffset(offset);
        if (mappedFile == null) return null;

        int relativePosition = (int) (offset - mappedFile.getFileFromOffset());

        SelectMappedBufferResult selectResult = mappedFile.selectMappedBuffer(relativePosition, size);
        if (selectResult != null) {
            try {
                ByteBuffer byteBuffer = selectResult.getByteBuffer();
                byteBuffer.limit(size);
                return MessageDecoder.decode(byteBuffer);
            } finally {
                selectResult.release();
            }
        }
        return null;
    }

    private MappedFileQueue getOrCreateLogQueue(long fileId) {
        return walFileMap.computeIfAbsent(fileId, id -> {
            String folderName = resolveFolder(id);
            String delayWalDir = storePath + File.separator + folderName;
            File dir = new File(delayWalDir);
            if (!dir.exists()) dir.mkdirs();
            return new MappedFileQueue(delayWalDir, DELAY_LOG_FILE_SIZE, allocateMappedFileService);
        });
    }

    public void deleteExpiredLogs(long expiredTimeBound) {
        walFileMap.keySet().removeIf(fileId -> {
            if (fileId < expiredTimeBound) {
                MappedFileQueue queue = walFileMap.get(fileId);
                queue.shutdown(1000 * 10);
                String folderName = resolveFolder(fileId);
                String delayWalDir = storePath + File.separator + folderName;
                deleteDirectory(new File(delayWalDir));
                walFileMap.remove(fileId);
                return true;
            }
            return false;
        });
    }

    private void deleteDirectory(File path) {
        if (path.exists()) {
            File[] files = path.listFiles();
            if (files != null) {
                for (File f : files) {
                    f.delete();
                }
            }
            path.delete();
        }
    }

}
