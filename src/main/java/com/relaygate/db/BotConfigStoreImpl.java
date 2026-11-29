package com.relaygate.db;

import com.relaygate.common.exception.ErrorCode;
import com.relaygate.common.exception.RelayException;
import com.relaygate.db.entity.BotConfigEntity;
import com.relaygate.db.mapper.BotConfigMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.List;

/**
 * bot_config 存取实现：DB 异常统一转 RelayException(PG_UNAVAILABLE)（配置读缓存的刷新线程捕获）。
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class BotConfigStoreImpl implements BotConfigStore {

    private final BotConfigMapper botConfigMapper;
    private final TransactionTemplate transactionTemplate;

    @Override
    public List<BotConfigEntity> loadAll() {
        try {
            return botConfigMapper.selectAll();
        } catch (DataAccessException e) {
            throw new RelayException(ErrorCode.PG_UNAVAILABLE, "bot_config 读取失败", e);
        }
    }

    @Override
    public boolean isEmpty() {
        try {
            return botConfigMapper.countAll() == 0;
        } catch (DataAccessException e) {
            throw new RelayException(ErrorCode.PG_UNAVAILABLE, "bot_config 计数失败", e);
        }
    }

    @Override
    public int seed(List<BotConfigEntity> seeds) {
        if (seeds == null || seeds.isEmpty()) {
            return 0;
        }
        try {
            // 编程式事务；多行单语句本身原子，包一层为后续扩展留位
            Integer inserted = transactionTemplate.execute(status -> botConfigMapper.insertOnConflictIgnore(seeds));
            return inserted == null ? 0 : inserted;
        } catch (DataAccessException e) {
            throw new RelayException(ErrorCode.PG_UNAVAILABLE, "bot_config 种子导入失败", e);
        }
    }

    @Override
    public int upsert(BotConfigEntity bot) {
        try {
            Integer written = transactionTemplate.execute(status -> botConfigMapper.upsert(bot));
            return written == null ? 0 : written;
        } catch (DataAccessException e) {
            throw new RelayException(ErrorCode.PG_UNAVAILABLE, "bot_config upsert 失败", e);
        }
    }

    @Override
    public String findAgentApiKeyCipher(String botKey) {
        try {
            return botConfigMapper.selectAgentApiKeyCipher(botKey);
        } catch (DataAccessException e) {
            throw new RelayException(ErrorCode.PG_UNAVAILABLE, "bot_config api-key 密文查询失败", e);
        }
    }
}
