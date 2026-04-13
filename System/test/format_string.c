#include <stdio.h>

int main(int argc, char **argv) {
    char msg[64] = "user input here";

    // BUG: passing a string directly as the format argument
    // If msg contains '%s', '%x', etc. the behaviour is undefined
    printf(msg);
    printf("\n");

    return 0;
}
