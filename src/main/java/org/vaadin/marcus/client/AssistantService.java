package org.vaadin.marcus.client;

import com.vaadin.flow.server.auth.AnonymousAllowed;
import com.vaadin.hilla.BrowserCallable;
import org.vaadin.marcus.langchain4j.LangChain4jAssistant;
import org.vaadin.marcus.service.Assistant;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

@BrowserCallable
@AnonymousAllowed
public class AssistantService {

    private final Assistant assistant; 

    public AssistantService(Assistant assistant){
        this.assistant = assistant;
    }

    public Flux<String> chat(String chatId, String userMessage) {
        Sinks.Many<String> sink = Sinks.many().unicast().onBackpressureBuffer(); 

        assistant.chat(chatId, userMessage)
            .onNext(sink::tryEmitNext)
            .onComplete(e -> sink.tryEmitComplete())
            .onError(sink::tryEmitError)
            .start();
            
        return sink.asFlux();
    }
}
