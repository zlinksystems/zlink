/* SPDX-License-Identifier: MPL-2.0
 * Native stand-in for the Unity test app (same behaviour, no Unity): used when the Unity editor is unavailable.
 * usage: device_probe <tokens.bin> <first_token_index> <duration_s> <exit_mode: destroy|abort> <protocol_hex> <clientbase> <scenario.txt>
 * Logs "ZLINK-UDP ..." lines to stdout. Reconnects with the next token after a disconnect. */
#include "zlink_udp_client.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <signal.h>
#ifdef _WIN32
#include <windows.h>
static double now_s(void){ LARGE_INTEGER f,c; QueryPerformanceFrequency(&f); QueryPerformanceCounter(&c); return (double)c.QuadPart/(double)f.QuadPart; }
static void sleep_ms(int ms){ Sleep(ms); }
#else
#include <time.h>
#include <unistd.h>
static double now_s(void){ struct timespec t; clock_gettime(CLOCK_MONOTONIC,&t); return t.tv_sec+t.tv_nsec*1e-9; }
static void sleep_ms(int ms){ usleep(ms*1000); }
#endif
static long rss_kb(void){
#ifdef _WIN32
    return 0;
#else
    FILE*f=fopen("/proc/self/status","r"); char l[256]; long v=0; if(!f)return 0;
    while(fgets(l,sizeof l,f)) if(!strncmp(l,"VmRSS:",6)){ v=atol(l+6); break; } fclose(f); return v;
#endif
}
static volatile int g_term;
static void on_term(int s){ (void)s; g_term=1; }
#define PROBE_PAYLOAD_MAX 48
typedef struct { double reliable_interval; int hz, max_burst, unreliable_channel, reliable_channel, unreliable_bytes, reliable_bytes; } scenario;
static int read_scenario(const char *path, scenario *s){
    FILE *f=fopen(path,"r"); char line[128], key[64]; double value;
    if(!f) return 0;
    while(fgets(line,sizeof line,f)) if(sscanf(line,"%63[^=]=%lf",key,&value)==2){
        if(!strcmp(key,"unreliable_hz")) s->hz=(int)value;
        else if(!strcmp(key,"reliable_interval_seconds")) s->reliable_interval=value;
        else if(!strcmp(key,"max_unreliable_burst")) s->max_burst=(int)value;
        else if(!strcmp(key,"unreliable_channel")) s->unreliable_channel=(int)value;
        else if(!strcmp(key,"reliable_channel")) s->reliable_channel=(int)value;
        else if(!strcmp(key,"unreliable_payload_bytes")) s->unreliable_bytes=(int)value;
        else if(!strcmp(key,"reliable_payload_bytes")) s->reliable_bytes=(int)value;
    }
    fclose(f); return s->hz>0 && s->reliable_interval>0 && s->max_burst>0 && s->reliable_channel == 0 && s->unreliable_channel >= 0 && s->unreliable_channel <= UINT8_MAX && s->unreliable_bytes>=4 && s->unreliable_bytes<=PROBE_PAYLOAD_MAX && s->reliable_bytes>=4 && s->reliable_bytes<=PROBE_PAYLOAD_MAX;
}
int main(int argc,char**argv){
    if(argc<8) return 64;
    const char*tokfile=argv[1]; int idx=atoi(argv[2]); double duration=atof(argv[3]);
    scenario cfg={0}; if(!read_scenario(argv[7],&cfg)) return 65;
    int abort_exit=!strcmp(argv[4],"abort");
    unsigned long long proto=strtoull(argv[5],NULL,16), base=strtoull(argv[6],NULL,10);
    signal(SIGINT,on_term); signal(SIGTERM,on_term);
    setvbuf(stdout,NULL,_IONBF,0);
    static uint8_t tok[2048]; zlink_udp_client*c=NULL; int connected=0, want=1; double t0=now_s(), next_conn=0, next_u=0, next_r=0, next_stat=10, conn_at=0, drain_deadline=0;
    long tx0=0,tx1=0,rx0=0,rx1=0,conns=0,discs=0; unsigned su=0,sr=0; zlink_udp_packet_event packets[32];
    printf("ZLINK-UDP start duration=%.0f hz=%d exit=%s pid=%d\n",duration,cfg.hz,argv[4],
#ifdef _WIN32
        (int)GetCurrentProcessId()
#else
        (int)getpid()
#endif
    );
    for(;;){
        double now=now_s()-t0;
        if(g_term){ printf("ZLINK-UDP SIGTERM received t=%.1f\n",now); break; }
        if(duration>0 && now>=duration){
            if(!drain_deadline){
                printf("ZLINK-UDP duration reached t=%.1f\n",now);
                drain_deadline=now+5.0;
            }
            if(abort_exit || !c || rx0>=tx0 || now>=drain_deadline) break;
        }
        if(want && !drain_deadline && now>=next_conn){
            FILE*f=fopen(tokfile,"rb"); if(!f){ printf("ZLINK-UDP token file open failed\n"); return 2; }
            fseek(f,(long)idx*2048,SEEK_SET); size_t n=fread(tok,1,2048,f); fclose(f);
            if(n!=2048){ printf("ZLINK-UDP tokens exhausted idx=%d\n",idx); return 3; }
            c=zlink_udp_client_create(proto,base+idx); if(!c){ printf("ZLINK-UDP create failed\n"); return 4; }
            int rc=zlink_udp_client_connect(c,tok,2048);
            printf("ZLINK-UDP connect token=%d clientId=%llu rc=%d t=%.2f\n",idx,base+idx,rc,now); idx++; want=0; connected=0;
        }
        if(c){
            int rc=zlink_udp_client_update_now(c); if(rc) printf("ZLINK-UDP update rc=%d\n",rc);
            size_t n=zlink_udp_client_poll_packet(c,packets,32); int dropped=0;
            for(size_t i=0;i<n;i++){
                zlink_udp_event *event = &packets[i].event;
                if(event->type==ZLINK_UDP_CONNECTED){ connected=1; conns++; conn_at=now; next_u=now; next_r=now; printf("ZLINK-UDP CONNECTED t=%.2f\n",now); }
                else if(event->type==ZLINK_UDP_DISCONNECTED){ discs++; printf("ZLINK-UDP DISCONNECTED reason=%d (%s) connected_for=%.1fs\n",event->reason,zlink_udp_client_disconnect_reason_string(event->reason),now-conn_at); dropped=1; }
                else if(event->type==ZLINK_UDP_MESSAGE){ if(!packets[i].info.unreliable){ rx0++; if(rx0<=5||rx0%60==0) printf("ZLINK-UDP MESSAGE ch=0 len=%zu n=%ld\n",event->len,rx0);} else { rx1++; if(rx1<=3) printf("ZLINK-UDP MESSAGE ch=1 len=%zu n=%ld\n",event->len,rx1);} }
                zlink_udp_event_release(event);
            }
            if(dropped){ zlink_udp_client_destroy(c); c=NULL; connected=0; want=1; next_conn=now+1.0; }
            else if(connected && !drain_deadline){
                uint8_t b[PROBE_PAYLOAD_MAX]; memset(b,0x5a,sizeof b);
                int guard=0; while(now>=next_u && guard++<cfg.max_burst){ next_u+=1.0/cfg.hz; memcpy(b,&su,4); su++; if(zlink_udp_client_send_unreliable(c,(uint8_t)cfg.unreliable_channel,0,1,b,cfg.unreliable_bytes)==ZLINK_UDP_SUBMIT_OK) tx1++; }
                if(now>=next_u+1) next_u=now;
                if(now>=next_r){ next_r+=cfg.reliable_interval; if(next_r<now) next_r=now+cfg.reliable_interval; memcpy(b,&sr,4); sr++; if(!zlink_udp_client_send(c,cfg.reliable_channel,b,cfg.reliable_bytes)) tx0++; }
            }
        }
        if(now>=next_stat){ next_stat+=10; printf("ZLINK-UDP STAT t=%.0f connected=%d tx0=%ld tx1=%ld rx0=%ld rx1=%ld connects=%ld disconnects=%ld rss_kb=%ld\n",now,connected,tx0,tx1,rx0,rx1,conns,discs,rss_kb()); }
        sleep_ms(8);
    }
    printf("ZLINK-UDP exiting mode=%s connected=%d tx0=%ld tx1=%ld rx0=%ld rx1=%ld connects=%ld disconnects=%ld\n",argv[5],connected,tx0,tx1,rx0,rx1,conns,discs);
    if(abort_exit) _exit(0);
    if(c){ printf("ZLINK-UDP destroy begin\n"); zlink_udp_client_destroy(c); printf("ZLINK-UDP destroy done\n"); }
    return 0;
}
