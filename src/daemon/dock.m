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

@interface TSIndexDockDelegate : NSObject <NSApplicationDelegate>
@end

@implementation TSIndexDockDelegate
- (NSApplicationTerminateReply)applicationShouldTerminate:(NSApplication *)sender {
    (void)sender;
    // This icon represents the daemon. Its lifetime is controlled by the daemon.
    return NSTerminateCancel;
}
@end

void tsindex_show_dock_icon(const unsigned char *png, size_t len) {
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
        __attribute__((objc_precise_lifetime)) TSIndexDockDelegate *delegate =
            [TSIndexDockDelegate new];
        app.delegate = delegate;
        if ([app setActivationPolicy:NSApplicationActivationPolicyRegular]) {
            app.applicationIconImage = icon;
            [app run];
        }
    }
}
