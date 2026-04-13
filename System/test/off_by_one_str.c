#include <stdio.h>
#include <string.h>

int main(void) {
    char src[] = "Hello, world!";
    // BUG: buffer is one byte too small to hold src + null terminator
    char dst[strlen(src)];

    strncpy(dst, src, strlen(src));
    // dst is not null-terminated — printf reads past the buffer
    printf("%s\n", dst);

    return 0;
}
