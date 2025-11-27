pipo_feed = cli_*
pipo_manager = server

all: feed broker clean

feed: feed.c utils.h
	gcc -o feed feed.c -pthread

broker: manager.c utils.h
	gcc -o manager manager.c -pthread

clean:
	rm -f $(pipo_manager) $(pipo_feed)