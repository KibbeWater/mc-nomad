package dev.mcnomad.velocity;

import com.velocitypowered.api.event.Subscribe;
import com.velocitypowered.api.event.player.KickedFromServerEvent;
import com.velocitypowered.api.event.player.PlayerChooseInitialServerEvent;
import com.velocitypowered.api.proxy.ProxyServer;
import com.velocitypowered.api.proxy.server.RegisteredServer;
import net.kyori.adventure.text.Component;
import net.kyori.adventure.text.format.NamedTextColor;
import org.slf4j.Logger;

import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Handles player routing to the active backend server and
 * redirection during migrations.
 */
public class ServerSwitcher {

    private final ProxyServer proxy;
    private final Logger logger;
    private final AtomicReference<String> activeBackend = new AtomicReference<>("homelab");
    private final AtomicReference<ProxyStatus> status = new AtomicReference<>(ProxyStatus.ONLINE);

    public ServerSwitcher(ProxyServer proxy, Logger logger) {
        this.proxy = proxy;
        this.logger = logger;
    }

    public void setActiveBackend(String backend) {
        String old = activeBackend.getAndSet(backend);
        logger.info("Active backend switched: {} -> {}", old, backend);
    }

    public String getActiveBackend() {
        return activeBackend.get();
    }

    public void setStatus(ProxyStatus newStatus) {
        status.set(newStatus);
        logger.info("Proxy status set to: {}", newStatus);
    }

    public ProxyStatus getStatus() {
        return status.get();
    }

    public int getPlayerCount() {
        return proxy.getPlayerCount();
    }

    @Subscribe
    public void onPlayerChooseInitialServer(PlayerChooseInitialServerEvent event) {
        ProxyStatus currentStatus = status.get();

        if (currentStatus == ProxyStatus.UNSTABLE) {
            event.getPlayer().disconnect(
                Component.text("Server unavailable — please contact the server operator.")
                    .color(NamedTextColor.RED)
            );
            logger.info("Rejected {} (UNSTABLE)", event.getPlayer().getUsername());
            return;
        }

        if (currentStatus == ProxyStatus.MIGRATING) {
            event.getPlayer().sendMessage(
                Component.text("Server is migrating, please wait...")
                    .color(NamedTextColor.YELLOW)
            );
        }

        Optional<RegisteredServer> target = proxy.getServer(activeBackend.get());
        if (target.isPresent()) {
            event.setInitialServer(target.get());
            logger.debug("Routing {} to active backend: {}",
                event.getPlayer().getUsername(), activeBackend.get());
        } else {
            logger.warn("Active backend '{}' not found in registered servers!", activeBackend.get());
        }
    }

    @Subscribe
    public void onKickedFromServer(KickedFromServerEvent event) {
        String kickedFrom = event.getServer().getServerInfo().getName();
        logger.info("Player {} kicked from {}", event.getPlayer().getUsername(), kickedFrom);

        // Try to redirect to the active backend if it's different from where they were kicked
        String active = activeBackend.get();
        if (!active.equals(kickedFrom)) {
            Optional<RegisteredServer> target = proxy.getServer(active);
            if (target.isPresent()) {
                event.setResult(KickedFromServerEvent.RedirectPlayer.create(
                    target.get(),
                    Component.text("Reconnecting to server...")
                        .color(NamedTextColor.GREEN)
                ));
                logger.info("Redirecting {} to {}", event.getPlayer().getUsername(), active);
                return;
            }
        }

        ProxyStatus currentStatus = status.get();
        if (currentStatus == ProxyStatus.UNSTABLE) {
            event.setResult(KickedFromServerEvent.DisconnectPlayer.create(
                Component.text("Server unavailable — please contact the server operator.")
                    .color(NamedTextColor.RED)
            ));
        } else if (currentStatus == ProxyStatus.MIGRATING) {
            event.setResult(KickedFromServerEvent.Notify.create(
                Component.text("Server is migrating. Please reconnect in a moment.")
                    .color(NamedTextColor.YELLOW)
            ));
        }
    }

    public enum ProxyStatus {
        ONLINE,
        MIGRATING,
        OFFLINE,
        /** No backend running; all connections are rejected with an operator error. */
        UNSTABLE
    }
}
