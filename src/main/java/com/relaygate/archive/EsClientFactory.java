package com.relaygate.archive;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.json.jackson.JacksonJsonpMapper;
import co.elastic.clients.transport.rest_client.RestClientTransport;
import com.relaygate.config.RelayProperties;
import org.apache.http.HttpHost;
import org.elasticsearch.client.RestClient;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * ES 客户端装配：低频路径（搬运 5s 一批 / 查询按需），单连接池即可；
 * 测试口径 xpack 关闭（无认证），生产开启后在此补认证头（README 生产化差异）。
 */
@Configuration
public class EsClientFactory {

    /** 共享底层 RestClient（连接池复用；生命周期随 Spring 容器关闭释放） */
    @Bean(destroyMethod = "close")
    public RestClient esRestClient(RelayProperties relayProperties) {
        return RestClient.builder(HttpHost.create(relayProperties.getArchive().getEsUrl())).build();
    }

    /** ES Java 客户端（RestClient 传输 + Jackson 映射，与业务 ObjectMapper 无关） */
    @Bean
    public ElasticsearchClient elasticsearchClient(RestClient esRestClient) {
        return new ElasticsearchClient(new RestClientTransport(esRestClient, new JacksonJsonpMapper()));
    }
}
