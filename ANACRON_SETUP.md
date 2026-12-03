# Daily run with user-level anacron

1. Install: `sudo apt install anacron` (or your distro's equivalent)
2. Create the folders and config (replace USER and the repo path):

   mkdir -p ~/.anacron/etc ~/.anacron/spool
   cat > ~/.anacron/etc/anacrontab << 'CFG'
   SHELL=/bin/bash
   PATH=/usr/local/bin:/usr/bin:/bin
   1  5  jiji-scrape  /home/USER/JIJI_Replica/run_scrape.sh >> /home/USER/jiji.log 2>&1
   CFG

   Meaning: every 1 day, wait 5 minutes after anacron starts, then run the script.

3. Make anacron start at boot and check hourly (`crontab -e`):

   @reboot sleep 120 && /usr/sbin/anacron -s -t $HOME/.anacron/etc/anacrontab -S $HOME/.anacron/spool
   0 * * * * /usr/sbin/anacron -s -t $HOME/.anacron/etc/anacrontab -S $HOME/.anacron/spool

   The hourly line is harmless: anacron only runs the job if a day has passed.
4. Git pushes must work without a prompt (SSH key loaded without passphrase, or a credential helper).
