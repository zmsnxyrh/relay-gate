package com.relaygate.db;

import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import com.relaygate.db.entity.DeadLetterEntity;
import com.relaygate.db.entity.DeadLetterStatus;
import com.relaygate.db.mapper.DeadLetterMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * dead_letter 存取实现：DB 异常统一转 RelayException(PG_UNAVAILABLE)（搬运工滞留 stream + 告警）。
 */
@Component
@RequiredArgsConstructor
public class DeadLetterStoreImpl implements DeadLetterStore {

    private final DeadLetterMapper deadLetterMapper;

    @Override
    public boolean archive(DeadLetterEntity entity) {
        try {
            return deadLetterMapper.insertOnConflictIgnore(entity) > 0;
        } catch (DataAccessException e) {
            throw new RelayException(ErrorCode.PG_UNAVAILABLE, "死信归档失败 msgId=" + entity.getMsgId(), e);
        }
    }

    @Override
    public boolean requeueReplayed(DeadLetterEntity entity) {
        try {
            return deadLetterMapper.requeueIfReplayed(entity) > 0;
        } catch (DataAccessException e) {
            throw new RelayException(ErrorCode.PG_UNAVAILABLE, "死信回炉失败 msgId=" + entity.getMsgId(), e);
        }
    }

    @Override
    public long count(String botKey, DeadLetterStatus status) {
        try {
            return deadLetterMapper.countBy(botKey, status == null ? null : status.getCode());
        } catch (DataAccessException e) {
            throw new RelayException(ErrorCode.PG_UNAVAILABLE, "死信计数失败", e);
        }
    }

    @Override
    public List<DeadLetterEntity> page(String botKey, DeadLetterStatus status, String orderBy, int page, int size) {
        try {
            long offset = Math.max(0L, (long) page * size);
            return deadLetterMapper.selectPage(botKey, status == null ? null : status.getCode(),
                    orderBy, size, offset);
        } catch (DataAccessException e) {
            throw new RelayException(ErrorCode.PG_UNAVAILABLE, "死信分页查询失败", e);
        }
    }

    @Override
    public List<DeadLetterEntity> replayable(String botKey, int limit) {
        try {
            return deadLetterMapper.selectByStatus(DeadLetterStatus.PENDING.getCode(), botKey, limit);
        } catch (DataAccessException e) {
            throw new RelayException(ErrorCode.PG_UNAVAILABLE, "死信重放取数失败", e);
        }
    }

    @Override
    public boolean markReplayed(long id) {
        try {
            return deadLetterMapper.markReplayed(id, java.time.OffsetDateTime.now()) > 0;
        } catch (DataAccessException e) {
            throw new RelayException(ErrorCode.PG_UNAVAILABLE, "死信标记重放失败 id=" + id, e);
        }
    }
}
