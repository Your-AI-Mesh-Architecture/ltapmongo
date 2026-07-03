package io.peer.ltap.jflow.annotation;


import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;

@Retention(RetentionPolicy.RUNTIME)
public @interface JsonTypeHint {
    String value() default "";
}
