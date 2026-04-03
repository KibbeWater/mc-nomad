package dev.mcnomad.velocity;

import com.google.inject.Inject;
import com.velocitypowered.api.event.Subscribe;
import com.velocitypowered.api.event.proxy.ProxyInitializeEvent;
import com.velocitypowered.api.event.proxy.ProxyShutdownEvent;
import com.velocitypowered.api.plugin.Plugin;
import com.velocitypowered.api.proxy.ProxyServer;
import org.slf4j.Logger;

@Plugin(
    id = "nomad",
    name = "mc-nomad",
    version = "0.1.0",
    description = "Coordinator integration for mc-nomad failover system",
    authors = {"mc-nomad"}
)
public class NomadPlugin {

    private final ProxyServer server;
    private final Logger logger;
    private CoordinatorLink coordinatorLink;
    private ServerSwitcher serverSwitcher;

    @Inject
    public NomadPlugin(ProxyServer server, Logger logger) {
        this.server = server;
        this.logger = logger;
    }

    @Subscribe
    public void onProxyInitialize(ProxyInitializeEvent event) {
        logger.info("mc-nomad plugin initializing...");

        serverSwitcher = new ServerSwitcher(server, logger);
        server.getEventManager().register(this, serverSwitcher);

        // Start the coordinator link on port 9802
        int port = 9802;
        coordinatorLink = new CoordinatorLink(server, logger, serverSwitcher, port);
        coordinatorLink.start();

        logger.info("mc-nomad plugin initialized. Listening for coordinator on port {}", port);
    }

    @Subscribe
    public void onProxyShutdown(ProxyShutdownEvent event) {
        logger.info("mc-nomad plugin shutting down...");
        if (coordinatorLink != null) {
            coordinatorLink.stop();
        }
    }
}
