package org.bsc.langgraph4j.hook;

import org.bsc.langgraph4j.RunnableConfig;
import org.bsc.langgraph4j.action.AsyncNodeActionWithConfig;
import org.bsc.langgraph4j.state.AgentState;

import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static java.util.concurrent.CompletableFuture.completedFuture;

public record NodeHooks<State extends AgentState>(
        BeforeCall<State> beforeCall,
        AfterCall<State> afterCall,
        WrapCall<State> wrapCall
) {

    public interface BeforeCall<State extends AgentState> {
        default CompletableFuture<Void> accept(State state, RunnableConfig config ) {
            return completedFuture(null);
        }
    }

    public interface AfterCall<State extends AgentState> {
        default CompletableFuture<Map<String, Object>> accept(State state, RunnableConfig config, Map<String, Object> result ) {
            return completedFuture(result);
        }
    }

    public interface WrapCall<State extends AgentState> {
        default CompletableFuture<Map<String, Object>> apply(State state, RunnableConfig config, AsyncNodeActionWithConfig<State> action) {
            return action.apply(state, config);
        }
    }

    public CompletableFuture<Map<String, Object>> apply(State state, RunnableConfig config, AsyncNodeActionWithConfig<State> action) {
        return beforeCall.accept( state, config)
                .thenCompose( (v) -> wrapCall.apply(state, config, action) )
                .thenCompose( result -> afterCall.accept( state, config, result ));
    }
}
