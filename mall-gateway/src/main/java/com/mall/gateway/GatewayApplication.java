package com.mall.gateway;

import com.mall.gateway.config.SeckillQueryLoadBalancer;
import com.mall.gateway.config.SeckillServiceLoadBalancer;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cloud.client.discovery.EnableDiscoveryClient;
import org.springframework.cloud.loadbalancer.annotation.LoadBalancerClient;
import org.springframework.cloud.loadbalancer.annotation.LoadBalancerClients;
import org.springframework.scheduling.annotation.EnableScheduling;

@EnableDiscoveryClient
@LoadBalancerClients({
        @LoadBalancerClient(name = SeckillQueryLoadBalancer.CLIENT, configuration = SeckillQueryLoadBalancer.class),
        @LoadBalancerClient(name = SeckillServiceLoadBalancer.SERVICE, configuration = SeckillServiceLoadBalancer.class)
})
@EnableScheduling
@SpringBootApplication
public class GatewayApplication {

    public static void main(String[] args) {
        SpringApplication.run(GatewayApplication.class, args);
    }
}
