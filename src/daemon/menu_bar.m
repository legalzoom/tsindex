#import <AppKit/AppKit.h>
#import <Security/AuthSession.h>
#include <dispatch/dispatch.h>
#include <errno.h>
#include <stdbool.h>
#include <sys/stat.h>
#include <unistd.h>

bool tsindex_has_graphical_session(void) {
    SessionAttributeBits attributes;
    return SessionGetInfo(callerSecuritySession, NULL, &attributes) == errSessionSuccess &&
           (attributes & sessionHasGraphicAccess) != 0;
}

void tsindex_show_menu_bar_icon(const unsigned char *png, size_t len) {
    struct stat lifetime_pipe;
    if (fstat(STDIN_FILENO, &lifetime_pipe) != 0 || !S_ISFIFO(lifetime_pipe.st_mode) ||
        !tsindex_has_graphical_session()) {
        return;
    }
    // The daemon never writes to stdin. EOF also arrives if it is hard-killed.
    dispatch_async(dispatch_get_global_queue(QOS_CLASS_DEFAULT, 0), ^{
        char byte;
        while (read(STDIN_FILENO, &byte, 1) < 0 && errno == EINTR) {}
        _exit(0);
    });
    @autoreleasepool {
        NSImage *icon = [[NSImage alloc] initWithData:[NSData dataWithBytes:png length:len]];
        if (icon == nil) {
            return;
        }
        [NSProcessInfo processInfo].processName = @"tsindex";
        NSApplication *app = [NSApplication sharedApplication];
        if (![app setActivationPolicy:NSApplicationActivationPolicyAccessory]) {
            return;
        }
        // Trim the supplied artwork's transparent margins at menu bar size.
        NSSize size = icon.size;
        NSRect artwork = NSMakeRect(size.width * 0.14, size.height * 0.12,
                                   size.width * 0.72, size.height * 0.72);
        NSImage *image = [NSImage imageWithSize:NSMakeSize(18, 18)
                                       flipped:NO
                                drawingHandler:^BOOL(NSRect rect) {
            [icon drawInRect:rect fromRect:artwork
                   operation:NSCompositingOperationSourceOver fraction:1.0];
            return YES;
        }];
        __attribute__((objc_precise_lifetime)) NSStatusItem *item =
            [NSStatusBar.systemStatusBar statusItemWithLength:NSVariableStatusItemLength];
        item.button.image = image;
        item.button.toolTip = @"tsindex daemon is running";
        [item.button setAccessibilityLabel:@"tsindex daemon is running"];
        [app run];
    }
}
