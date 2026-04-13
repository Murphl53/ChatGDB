#include <stdio.h>
#include <stdlib.h>
#include <string.h>

int main(void) {
    char *buf = malloc(64);
    if (!buf) return 1;

    strcpy(buf, "hello");
    printf("Before free: %s\n", buf);

    free(buf);

    // BUG: accessing memory after it has been freed
    printf("After free: %s\n", buf);

    return 0;
}
