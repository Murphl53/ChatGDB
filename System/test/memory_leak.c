#include <stdio.h>
#include <stdlib.h>
#include <string.h>

char *make_greeting(const char *name) {
    char *buf = malloc(128);
    if (!buf) return NULL;
    snprintf(buf, 128, "Hello, %s!", name);
    return buf;
}

int main(void) {
    for (int i = 0; i < 5; i++) {
        char *msg = make_greeting("world");
        printf("%s\n", msg);
        // BUG: msg is never freed — memory leak on every iteration
    }
    return 0;
}
